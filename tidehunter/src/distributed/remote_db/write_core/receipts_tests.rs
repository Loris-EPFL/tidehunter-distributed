use super::*;
use crate::distributed::types::{BatchId, BatchVersion, PayloadDigest};

fn receipt(operation: u8, sequence: u64) -> RecentReceipt {
    RecentReceipt {
        id: BatchId {
            database: [1; 16],
            operation: [operation; 16],
        },
        version: BatchVersion { epoch: 3, sequence },
        digest: PayloadDigest([sequence as u8; 32]),
    }
}

#[test]
fn the_probe_index_is_power_of_two_sharded() {
    for parallelism in [1, 3, 7, 64, 1000] {
        let index = ReceiptIndex::new(parallelism);
        assert!(index.shard_count().is_power_of_two());
        assert!((64..=4096).contains(&index.shard_count()));
        assert_eq!(index.len(), 0);
    }
}

#[test]
fn window_keeps_the_newest_receipts_and_evicts_the_oldest() {
    let window = ReceiptWindow::with_capacity(2);
    window.push(receipt(1, 1));
    window.push(receipt(2, 2));
    window.push(receipt(3, 3));
    assert_eq!(window.len(), 2);
    assert!(window.get(&[1; 16]).is_none());
    assert_eq!(window.get(&[2; 16]).unwrap().version.sequence, 2);
    assert_eq!(window.get(&[3; 16]).unwrap().version.sequence, 3);
}

#[test]
fn reapplied_operation_keeps_only_its_newer_version() {
    let window = ReceiptWindow::with_capacity(2);
    window.push(receipt(7, 1));
    window.push(receipt(7, 9));
    assert_eq!(window.len(), 1);
    assert_eq!(window.get(&[7; 16]).unwrap().version.sequence, 9);
    // The stale push of the re-applied id is the oldest slot, so it leaves
    // first: the next push keeps the newer version, the one after evicts it.
    window.push(receipt(8, 10));
    assert_eq!(window.len(), 2);
    window.push(receipt(9, 11));
    assert_eq!(window.len(), 2);
    assert!(window.get(&[7; 16]).is_none());
    assert_eq!(window.get(&[8; 16]).unwrap().version.sequence, 10);
    assert_eq!(window.get(&[9; 16]).unwrap().version.sequence, 11);
}

/// The S7 negative control: a window shorter than the retry distance makes
/// the write re-apply, and a re-application is a fresh, effect-free write —
/// never an abort and never a wrong version.
#[test]
fn a_short_window_reapplies_instead_of_aborting() {
    let window = ReceiptWindow::with_capacity(8);
    for index in 0..8 {
        window.push(receipt(index as u8 + 1, index));
    }
    assert!(window.get(&[1; 16]).is_some());
    window.push(receipt(9, 8));
    assert!(window.get(&[1; 16]).is_none());
    assert_eq!(window.len(), 8);
    // Re-applying the forgotten operation is accepted and becomes the
    // newest entry, not a conflict.
    window.push(receipt(1, 9));
    assert_eq!(window.get(&[1; 16]).unwrap().version.sequence, 9);
}

/// A publisher can take its ordinal and reach the slot only after a whole
/// window was published. The newer receipt of that slot stays, in either order.
#[test]
fn a_late_push_does_not_displace_a_newer_one_in_its_slot() {
    let in_order = ReceiptWindow::with_capacity(1);
    in_order.push_at(0, receipt(1, 1));
    in_order.push_at(1, receipt(2, 2));
    let reversed = ReceiptWindow::with_capacity(1);
    reversed.push_at(1, receipt(2, 2));
    reversed.push_at(0, receipt(1, 1));
    for (order, window) in [("in order", in_order), ("reversed", reversed)] {
        assert_eq!(window.len(), 1, "{order}");
        assert!(window.get(&[1; 16]).is_none(), "{order}");
        assert_eq!(window.get(&[2; 16]).unwrap().version.sequence, 2, "{order}");
    }
}

/// The index keeps the latest push of an operation whichever push reaches it
/// last, and the departure of the older push does not remove the newer one.
#[test]
fn an_older_push_of_the_same_operation_does_not_answer_for_it() {
    let window = ReceiptWindow::with_capacity(4);
    window.push_at(1, receipt(7, 9));
    window.push_at(0, receipt(7, 1));
    assert_eq!(window.get(&[7; 16]).unwrap().version.sequence, 9);
    window.push_at(4, receipt(8, 10));
    assert_eq!(window.get(&[7; 16]).unwrap().version.sequence, 9);
}

/// A probe between the slot write and the index write of an evicting push still
/// sees the displaced receipt and misses the new one; it never sees a mixture.
#[test]
fn a_probe_during_an_eviction_sees_whole_receipts() {
    let window = ReceiptWindow::with_capacity(1);
    window.push(receipt(1, 1));
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (resume, resumed) = std::sync::mpsc::sync_channel(1);
    *window.ring.pause.lock() = Some((entered, resumed));
    let pusher = {
        let window = window.clone();
        std::thread::spawn(move || window.push(receipt(2, 2)))
    };
    paused
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("the push reached its index write");
    let displaced = window.get(&[1; 16]).expect("the displaced receipt");
    assert_eq!(displaced.version.sequence, 1);
    assert_eq!(displaced.digest, receipt(1, 1).digest);
    assert!(window.get(&[2; 16]).is_none());
    resume.send(()).expect("resume the push");
    pusher.join().expect("pusher thread");
    assert!(window.get(&[1; 16]).is_none());
    assert_eq!(window.get(&[2; 16]).unwrap().version.sequence, 2);
}

/// Publishers on many threads leave exactly the last `capacity` pushes: no
/// receipt is lost from the window and none stays behind in the index.
#[test]
fn concurrent_pushes_leave_a_full_window() {
    let window = ReceiptWindow::with_capacity(64);
    std::thread::scope(|scope| {
        for thread in 0..8u64 {
            let window = &window;
            scope.spawn(move || {
                for index in 0..512u64 {
                    let mut receipt = receipt(0, index);
                    receipt.id.operation[..8]
                        .copy_from_slice(&(thread << 32 | index).to_be_bytes());
                    window.push(receipt);
                }
            });
        }
    });
    assert_eq!(window.len(), 64);
    assert_eq!(window.iter().count(), 64);
}

/// The byte count is kept on push; it must equal what a walk of the ring and
/// of every shard finds, across growth, eviction and re-application.
#[test]
fn the_byte_count_follows_every_capacity_change() {
    let window = ReceiptWindow::with_capacity(512);
    let ring = 512 * std::mem::size_of::<RingSlot>();
    for index in 0..2048u64 {
        let mut receipt = receipt(0, index);
        // Every third push re-applies an operation still in the window.
        let operation = if index % 3 == 2 { index - 1 } else { index };
        receipt.id.operation[..8].copy_from_slice(&operation.to_be_bytes());
        window.push(receipt);
        let walked = ring + window.index.walked_bytes();
        assert_eq!(window.resident_bytes(), walked, "after push {index}");
    }
}

#[test]
fn resident_bound_covers_the_fixed_window() {
    let window = ReceiptWindow::new();
    // The bound must hold at the full cap, not only below it: a full ring is
    // the production steady state.
    for index in 0..WAL_REPLAY_WINDOW_BATCHES {
        let mut operation = [0u8; 16];
        operation[..8].copy_from_slice(&(index as u64).to_be_bytes());
        let mut receipt = receipt(0, index as u64);
        receipt.id.operation = operation;
        window.push(receipt);
    }
    assert_eq!(window.len(), WAL_REPLAY_WINDOW_BATCHES);
    assert!(window.resident_bytes() <= ReceiptWindow::resident_bound());
    assert!(
        ReceiptWindow::resident_bound()
            >= WAL_REPLAY_WINDOW_BATCHES * std::mem::size_of::<RecentReceipt>()
    );
}
