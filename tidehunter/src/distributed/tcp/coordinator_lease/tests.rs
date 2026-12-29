//! Owner coordinator-lease cell: grant, holder exclusivity, expiry margin and
//! the lapsed gate. Every premise is injected through `renew_at`, so no test
//! depends on a wall clock.

use super::*;

const HOLDER_A: [u8; 16] = [1; 16];
const HOLDER_B: [u8; 16] = [2; 16];

fn cell_at_epoch(epoch: u64) -> CoordinatorLeaseCell {
    let cell = CoordinatorLeaseCell::new();
    cell.activate(epoch, HOLDER_A);
    cell
}

#[test]
fn stale_authority_epoch_is_refused() {
    let cell = cell_at_epoch(3);
    let error = cell
        .renew_at(Instant::now(), 2, HOLDER_A, 5_000)
        .expect_err("a renewal of another epoch must be refused");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "a stale authoritative epoch is a permission error: {error}"
    );
    assert_eq!(
        error.to_string(),
        "stale coordinator lease authority",
        "the refusal names the stale authority"
    );
}

#[test]
fn second_holder_is_refused_while_the_lease_is_valid() {
    let cell = cell_at_epoch(1);
    let now = Instant::now();
    assert_eq!(
        cell.renew_at(now, 1, HOLDER_A, 5_000)
            .expect("the first grant succeeds"),
        5_000,
        "the first grant carries the requested duration"
    );
    let error = cell
        .renew_at(now + Duration::from_secs(1), 1, HOLDER_B, 5_000)
        .expect_err("another incarnation must not share a valid lease");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "a second holder is a permission error: {error}"
    );
    assert_eq!(
        error.to_string(),
        "coordinator lease held by another incarnation",
        "the refusal names the current holder rule"
    );
}

#[test]
fn another_holder_is_refused_before_the_first_grant_and_after_expiry() {
    let cell = cell_at_epoch(1);
    let now = Instant::now();
    assert!(
        cell.renew_at(now, 1, HOLDER_B, 5_000).is_err(),
        "only the holder that fenced the epoch takes its first grant"
    );
    cell.renew_at(now, 1, HOLDER_A, 5_000)
        .expect("the fencing holder is granted");
    let long_after = now + Duration::from_secs(3_600);
    assert!(
        cell.renew_at(long_after, 1, HOLDER_B, 5_000).is_err(),
        "an epoch never changes its holder"
    );
}

#[test]
fn a_fence_by_another_holder_is_refused_and_a_repeated_one_changes_nothing() {
    let cell = cell_at_epoch(3);
    cell.renew_at(Instant::now(), 3, HOLDER_A, 5_000)
        .expect("the holder is granted");
    let error = cell
        .check_holder(3, HOLDER_B)
        .expect_err("a copy of the directory must not fence the same epoch");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(
        error
            .to_string()
            .contains("this database is open elsewhere, from a copy of its directory"),
        "{error}"
    );
    cell.check_holder(3, HOLDER_A)
        .expect("the holder repeats its own fence");
    cell.check_holder(4, HOLDER_B)
        .expect("a newer generation is a takeover, judged by the inventory");
    cell.state.lock().lapsed = true;
    cell.activate(3, HOLDER_A);
    assert!(
        cell.is_lapsed() && cell.state.lock().expires.is_some(),
        "a repeated fence keeps the grant and the lapse"
    );
}

#[test]
fn lapsed_cell_refuses_writes_and_renewals() {
    let cell = cell_at_epoch(1);
    cell.state.lock().lapsed = true;
    let error = cell
        .check_writable(1)
        .expect_err("a lapsed epoch must refuse writes");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "a lapsed lease is a permission error: {error}"
    );
    assert_eq!(
        error.to_string(),
        "coordinator lease lapsed",
        "the refusal names the lapse"
    );
    assert!(
        cell.check_writable(9).is_ok(),
        "another epoch is refused by its own authority check, not by this lapse"
    );
    let error = cell
        .renew_at(Instant::now(), 1, HOLDER_A, 5_000)
        .expect_err("a lapsed epoch must refuse renewals");
    assert_eq!(
        error.to_string(),
        "coordinator lease lapsed",
        "a renewal cannot revive a lapsed epoch"
    );
}

#[test]
fn granted_duration_is_clamped() {
    let cell = cell_at_epoch(1);
    let now = Instant::now();
    assert_eq!(
        cell.renew_at(now, 1, HOLDER_A, 10)
            .expect("a short grant is clamped"),
        MIN_LEASE_MS,
        "a duration below the minimum becomes the minimum"
    );
    assert_eq!(
        cell.renew_at(now, 1, HOLDER_A, 60_000)
            .expect("a long grant is clamped"),
        MAX_LEASE_MS,
        "a duration above the maximum becomes the maximum"
    );
}

#[test]
fn a_stopped_watchdog_returns_at_once() {
    let cell = cell_at_epoch(1);
    cell.stop_waiting();
    assert_eq!(
        cell.wait_lapse(),
        None,
        "a stopped watchdog must not report a lapse"
    );
}

/// A stop issued between the watchdog's predicate check and its park must not
/// be lost. parking_lot's `Condvar` drops a notify that finds no registered
/// waiter, so the stop predicate has to be written under the cell lock the
/// checker and the parker share.
#[test]
fn stop_between_the_check_and_the_park_still_wakes_the_watchdog() {
    use crate::distributed::test_bounds::PROGRESS_CAP;
    let cell = Arc::new(CoordinatorLeaseCell::new());
    let (entered, check_to_park) = std::sync::mpsc::sync_channel(0);
    let (resume, resume_rx) = std::sync::mpsc::sync_channel(0);
    cell.pause_before_next_park(move || {
        let _ = entered.send(());
        let _ = resume_rx.recv();
    });
    let (finished, watchdog_exited) = std::sync::mpsc::sync_channel(1);
    let watchdog = {
        let cell = Arc::clone(&cell);
        std::thread::spawn(move || {
            assert_eq!(cell.wait_lapse(), None, "the stop must end the wait");
            let _ = finished.send(());
        })
    };
    check_to_park
        .recv_timeout(PROGRESS_CAP)
        .expect("the watchdog never reached the check-to-park window");
    let stopper = {
        let cell = Arc::clone(&cell);
        std::thread::spawn(move || cell.stop_waiting())
    };
    // Either the stop already ran before the check (the watchdog reads it) or
    // it waits for the cell lock until the watchdog parks. Releasing the hook
    // now must end the wait in both orders.
    resume.send(()).expect("the watchdog resumed");
    stopper.join().expect("the stop completed");
    assert_eq!(
        watchdog_exited.recv_timeout(PROGRESS_CAP),
        Ok(()),
        "the watchdog missed the stop and stayed parked"
    );
    watchdog.join().expect("the watchdog thread completed");
}

#[test]
fn a_stale_seal_leaves_the_newer_epoch_lease_alone() {
    let cell = CoordinatorLeaseCell::new();
    let now = Instant::now();
    cell.activate(1, HOLDER_A);
    cell.renew_at(now, 1, HOLDER_A, 5_000)
        .expect("epoch 1 grants");
    // A new authority fences; the old Seal arrives afterwards.
    cell.activate(2, HOLDER_A);
    cell.renew_at(now, 2, HOLDER_A, 5_000)
        .expect("epoch 2 grants");
    cell.deactivate(1);
    assert!(!cell.is_lapsed(), "the newer epoch is not lapsed");
    assert_eq!(
        cell.renew_at(now, 2, HOLDER_A, 1_000)
            .expect("epoch 2 still renews after the stale Seal"),
        1_000,
        "the newer epoch keeps its lease"
    );
    cell.deactivate(2);
    let error = cell
        .renew_at(now, 2, HOLDER_A, 1_000)
        .expect_err("a sealed epoch grants nothing");
    assert_eq!(
        error.to_string(),
        "stale coordinator lease authority",
        "the sealed epoch is inactive"
    );
}

/// A closing skip frame goes through the same submission choke point as a data
/// frame: an expired lease refuses it before any DMA and writes no marker.
#[test]
fn an_expired_lease_refuses_the_closing_skip_frame() {
    use crate::distributed::tcp::leased_tests::Fixture;

    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    let leased = client
        .lease_live_extent(1)
        .expect("the fixture owner grants a lease");
    client
        .install_leased_extent(leased)
        .expect("the extent opens");
    client.set_lease_validity(Arc::new(
        crate::distributed::remote_db::coordinator_lease::LeaseValidity::expired_for_test(),
    ));
    let before = fixture.metrics.snapshot().counts.leased_skip_markers;
    let refused = client
        .write_leased_skip()
        .expect_err("an expired lease refuses the closing skip frame");
    assert!(
        refused.to_string().contains("coordinator lease lapsed"),
        "{refused}"
    );
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_skip_markers,
        before,
        "no skip marker is written after expiry"
    );
}
