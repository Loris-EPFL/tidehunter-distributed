//! Unit coverage for the owed-work count, also run under Miri.

use super::Owed;
use std::sync::mpsc;
use std::thread;

const ITEMS: usize = 200;

/// One item stays owed while other items start on one thread and finish on
/// another, each on its own shard. The count never reads zero, and it reads
/// zero once the held item is finished.
#[test]
fn an_owed_item_is_never_counted_away_by_other_items() {
    let owed = Owed::new(4);
    owed.start(0);
    let (hand_off, handed) = mpsc::sync_channel::<()>(1);
    thread::scope(|scope| {
        let owed = &owed;
        scope.spawn(move || {
            for _ in 0..ITEMS {
                owed.start(1);
                hand_off
                    .send(())
                    .unwrap_or_else(|_| panic!("the finisher left"));
            }
        });
        let finisher = scope.spawn(move || {
            while handed.recv().is_ok() {
                owed.finish(2);
            }
        });
        while !finisher.is_finished() {
            assert!(owed.count() >= 1, "the held item was counted away");
            thread::yield_now();
        }
    });
    assert_eq!(owed.count(), 1);
    owed.finish(3);
    assert_eq!(owed.count(), 0);
}
