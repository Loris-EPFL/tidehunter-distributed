//! Owner holder cell: one holder per generation, no expiry, and the gate a
//! superseded client's write steps meet.

use super::*;

const HOLDER_A: [u8; 16] = [1; 16];
const HOLDER_B: [u8; 16] = [2; 16];

fn cell_at_epoch(epoch: u64) -> HolderCell {
    let cell = HolderCell::default();
    cell.bind(epoch, HOLDER_A);
    cell
}

#[test]
fn only_the_fencing_open_holds_its_generation() {
    let cell = cell_at_epoch(3);
    assert_eq!(cell.state(3, HOLDER_A), HolderState::Held);
    assert_eq!(cell.state(3, HOLDER_B), HolderState::TakenOver, "a copy");
    assert_eq!(
        cell.state(2, HOLDER_A),
        HolderState::TakenOver,
        "an older open"
    );
    assert_eq!(
        cell.state(4, HOLDER_A),
        HolderState::Unheld,
        "nobody fenced it"
    );
    let restarted = HolderCell::default();
    assert_eq!(restarted.state(3, HOLDER_A), HolderState::Unheld);
}

#[test]
fn a_fence_by_another_holder_of_the_held_generation_is_refused() {
    let cell = cell_at_epoch(3);
    let error = cell
        .check_fence(3, HOLDER_B)
        .expect_err("a copy of the directory must not fence the same epoch");
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(
        error
            .to_string()
            .contains("this database is open elsewhere, from a copy of its directory"),
        "{error}"
    );
    cell.check_fence(3, HOLDER_A)
        .expect("the holder repeats its own fence");
    cell.check_fence(4, HOLDER_B)
        .expect("a newer generation is a takeover, judged by the inventory");
}

/// The closing skip frame of a superseded writer is refused before any DMA and
/// no marker is written.
#[test]
fn a_superseded_writer_writes_no_closing_skip_frame() {
    use crate::distributed::tcp::leased_tests::Fixture;

    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    let leased = client
        .lease_live_extent(1)
        .expect("the fixture owner grants a lease");
    client
        .install_leased_extent(leased)
        .expect("the extent opens");
    let superseded = Arc::new(AtomicBool::new(false));
    client.set_superseded_flag(Arc::clone(&superseded));
    superseded.store(true, Ordering::Release);
    let before = fixture.metrics.snapshot().counts.leased_skip_markers;
    let refused = client
        .write_leased_skip()
        .expect_err("a superseded writer refuses the closing skip frame");
    assert!(
        refused.to_string().contains("no longer holds the database"),
        "{refused}"
    );
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_skip_markers,
        before,
        "no skip marker is written after a takeover"
    );
}

#[test]
fn a_newer_fence_takes_over_and_a_stale_seal_keeps_it() {
    let cell = cell_at_epoch(1);
    cell.bind(2, HOLDER_B);
    assert_eq!(cell.state(1, HOLDER_A), HolderState::TakenOver);
    cell.release(1);
    assert_eq!(
        cell.state(2, HOLDER_B),
        HolderState::Held,
        "a stale Seal changes nothing"
    );
    cell.release(2);
    assert_eq!(
        cell.state(2, HOLDER_B),
        HolderState::Unheld,
        "a sealed generation has no holder"
    );
    assert_eq!(
        cell.state(1, HOLDER_A),
        HolderState::TakenOver,
        "the newer open closed; the older one stays superseded"
    );
}
