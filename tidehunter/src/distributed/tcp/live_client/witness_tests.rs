//! Committed-prefix witness behaviour of the leased write path (design §6.1).
//!
//! These tests run the production leased writer against the loopback
//! ordinary-file NVMe fixture: real encode, submission, CQEs and owner
//! adoption, with the commit ledger on a local path exactly as `remote_db`
//! installs it.

use super::leased_tests::Fixture;
use super::*;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::remote_db::RecoveryContract;
use crate::distributed::write_timeline::WriteTimeline;

/// Upper bound on one observed-progress loop of this module. Every loop waits
/// on a queue or ledger signal (a retired operation, a released frame, a
/// failed result), never on a fixed sleep.
const WITNESS_PROGRESS_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

/// Drive the ring until every submitted write operation has retired. A
/// withheld completion is retired too: it moved from the queue's operation map
/// into the test's hold list, so `outstanding` reaches zero either way.
fn retire_writes(
    client: &mut crate::distributed::tcp::Client,
    released: &mut Vec<(u64, Vec<crate::distributed::storage::DurableBatch>)>,
) {
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client
        .live_writer
        .as_ref()
        .is_none_or(|writer| writer.io.outstanding() != 0)
    {
        assert!(
            Instant::now() < deadline,
            "the ring must retire every submitted write before the deadline"
        );
        // The wait submits and blocks; only the progress pass reaps, and a
        // withheld completion is reaped into the hold list (so it still
        // retires from `outstanding`).
        client
            .wait_leased_flights(false)
            .expect("wait for a completion");
        client
            .progress_leased_flights(released, None)
            .expect("reap the submitted writes");
    }
}

/// Open a unique ledger for `client` and return the directory that owns it.
fn ledger(
    client: &mut crate::distributed::tcp::Client,
    name: &str,
) -> (tempdir::TempDir, std::path::PathBuf) {
    let directory = tempdir::TempDir::new(name).expect("a unique ledger directory");
    let path = directory.path().join("commit-2.log");
    client
        .set_live_commit_ledger(&path)
        .expect("open the commit ledger");
    (directory, path)
}

/// A writer on the opt-in committed-prefix-witness contract. The database
/// default is `native`, so every test of this module selects the opt-in
/// contract explicitly, exactly as a config document does.
fn witness_writer(fixture: &Fixture) -> crate::distributed::tcp::Client {
    let mut client = fixture.writer();
    client.set_recovery_contract(RecoveryContract::CommittedWitness);
    client
}

/// A recovery reader on the opt-in contract, for the open path's bound.
fn witness_client(fixture: &Fixture) -> crate::distributed::tcp::Client {
    let mut client = fixture.client();
    client.set_recovery_contract(RecoveryContract::CommittedWitness);
    client
}

#[test]
fn a_released_receipt_has_a_durable_commit_record() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, path) = ledger(&mut client, "leased-witness-record");
    let timeline = WriteTimeline::default();
    let receipts = client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2)
        .expect("the frame is released");
    assert_eq!(receipts.len(), 1, "one batch was written");
    let (written, _, _) = client.leased_test_frontier();
    let (end, count, digest) = client
        .leased_test_commit(1)
        .expect("a released receipt must have a commit record");
    assert_eq!(
        end, written,
        "the witness must cover exactly the released prefix"
    );
    assert_eq!(count, 1, "the witness carries the released receipt count");
    assert!(
        written > 0,
        "the fixture must have advanced the written end: {written}"
    );
    drop(client);
    // The recovery reader opens a second handle of the same file: the cut is
    // durable, not process state.
    let recovered = super::commit::CommitLedger::open(&path).expect("reopen the ledger");
    let record = recovered.durable(1).expect("the record survives a reopen");
    assert_eq!(record.committed_end, end, "recovery reads the same cut");
    assert_eq!(record.frame_count, count, "recovery reads the same count");
    assert_eq!(
        record.receipt_digest, digest,
        "recovery reads the same receipt digest"
    );
}

#[test]
fn an_unwritable_witness_blocks_the_acknowledgement() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, path) = ledger(&mut client, "leased-witness-failure");
    let leased = client.lease_live_extent(1).expect("lease");
    client.install_leased_extent(leased).expect("install");
    let start = client.leased_test_frontier().0;
    client.leased_test_fail_commit();
    let timeline = WriteTimeline::default();
    let result = client.submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2);
    assert!(
        result.is_err(),
        "a frame whose witness cannot be written must fail, not be acknowledged"
    );
    assert_eq!(
        client.leased_test_frontier().0,
        start,
        "no receipt may be released without a durable commit record"
    );
    assert_eq!(
        client
            .leased_test_commit(1)
            .map(|record| (record.0, record.1)),
        Some((start, 0)),
        "the failed frame commit leaves the witnessed-empty epoch"
    );
    let recovered = super::commit::CommitLedger::open(&path).expect("reopen the ledger");
    assert_eq!(
        recovered
            .durable(1)
            .map(|record| (record.committed_end, record.frame_count)),
        Some((start, 0)),
        "the durable cut is the empty epoch, not the unacknowledged frame"
    );
}

#[test]
fn a_frame_above_the_committed_prefix_is_not_released() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, _path) = ledger(&mut client, "leased-witness-out-of-order");
    client.leased_test_set_window(4);
    client.leased_test_single_batch_groups();
    // Frame 1 is reaped but withheld: frame 2's completion arrives first.
    client.leased_test_hold_completions(&[1]);
    let start = client.leased_test_frontier().0;
    let timeline = WriteTimeline::default();
    let first = client
        .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
        .expect("submit frame 1");
    let second = client
        .submit_leased_group(1, vec![fixture.batch(1)], &timeline, 2, false, false)
        .expect("submit frame 2");
    assert!(
        matches!(first, LeasedSubmit::Submitted(1)),
        "the first frame takes the first completion id"
    );
    assert!(
        matches!(second, LeasedSubmit::Submitted(2)),
        "the second frame takes the second completion id"
    );
    // Both CQEs are reaped; frame 1's stays withheld while frame 2 completes.
    let mut released = Vec::new();
    retire_writes(&mut client, &mut released);
    assert!(
        released.is_empty(),
        "frame 2 completed out of order but frame 1 is unproven"
    );
    assert_eq!(
        client
            .leased_test_commit(1)
            .map(|(end, count, _)| (end, count)),
        Some((start, 0)),
        "the witness must stay at the witnessed-empty epoch"
    );
    assert_eq!(
        client.leased_test_frontier().0,
        start,
        "written_end, the released prefix, must not pass the witness"
    );
    // Proving frame 1 releases both in prefix order under one record.
    client.leased_test_release_held();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while released.len() < 2 {
        assert!(
            Instant::now() < deadline,
            "the committed prefix must release both frames"
        );
        client
            .progress_leased_flights(&mut released, None)
            .expect("harvest both frames");
    }
    assert_eq!(
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2],
        "released frames must be the committed prefix in frame order"
    );
    let (end, count, _) = client
        .leased_test_commit(1)
        .expect("both released frames are committed");
    assert_eq!(
        client.leased_test_frontier().0,
        end,
        "the released prefix is exactly the committed prefix"
    );
    assert_eq!(count, 2, "one record covers both released frames");
}

#[test]
fn a_new_extent_never_starts_below_the_committed_witness() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, _path) = ledger(&mut client, "leased-witness-floor");
    let timeline = WriteTimeline::default();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2)
        .expect("write one committed frame");
    let committed = client.leased_test_commit(1).expect("a record").0;
    let mut released = Vec::new();
    client
        .close_leased_extent(&mut released, None)
        .expect("close the first extent");
    let leased = client.lease_live_extent(1).expect("second lease");
    assert!(
        leased.extent.start >= committed,
        "a lease at {} would reuse committed positions below {committed}",
        leased.extent.start
    );
}

#[test]
fn a_rejected_frame_fails_stop_and_stays_out_of_the_witness() {
    // Test 6b: a definite rejection is not retried, nothing is written over the
    // slot, and the frame never reaches the committed prefix.
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, _path) = ledger(&mut client, "leased-witness-einval");
    client.leased_test_hold_completions(&[1]);
    let start = client.leased_test_frontier().0;
    client.leased_test_fail_flight(1, -libc::EINVAL);
    let timeline = WriteTimeline::default();
    let submitted = client
        .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
        .expect("the frame is submitted");
    assert!(
        matches!(submitted, LeasedSubmit::Submitted(1)),
        "the rejected frame takes the first completion id"
    );
    let mut released = Vec::new();
    retire_writes(&mut client, &mut released);
    client.leased_test_release_held();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    let error = loop {
        match client.progress_leased_flights(&mut released, None) {
            Ok(()) => assert!(
                Instant::now() < deadline,
                "a rejected completion must fail the stream"
            ),
            Err(error) => break error,
        }
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "EINVAL is the device's verdict, not a resumable break"
    );
    assert!(
        !crate::distributed::tcp::is_transient_break(&error),
        "a definite rejection must never be retried at the same offset"
    );
    assert!(
        released.is_empty(),
        "a rejected frame has no receipt to release"
    );
    assert_eq!(
        client
            .leased_test_commit(1)
            .map(|(end, count, _)| (end, count)),
        Some((start, 0)),
        "a rejected frame must not advance the committed prefix"
    );
    assert_eq!(
        client.leased_test_write_submissions().len(),
        1,
        "a rejected command is never resubmitted at the same offset"
    );
    assert!(
        client.progress_leased_flights(&mut released, None).is_err(),
        "the stream stays failed after a definite rejection"
    );
}

#[test]
fn a_crash_before_the_first_commit_leaves_a_witnessed_empty_epoch() {
    // The advisory case: an epoch whose coordinator dies before it commits
    // anything must still bound the owner's replay. Installing the extent
    // writes that empty witnessed prefix before any frame can be admitted.
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, path) = ledger(&mut client, "leased-witness-empty-epoch");
    let leased = client.lease_live_extent(1).expect("lease");
    let start = leased.extent.start;
    let epoch = leased.extent.segment.epoch;
    client.install_leased_extent(leased).expect("install");
    assert_eq!(
        client
            .leased_test_commit(epoch)
            .map(|record| (record.0, record.1)),
        Some((start, 0)),
        "the extent is witnessed empty before its first frame is admitted"
    );
    // Crash after the data write, before any commit: the frame is written and
    // CRC-valid but must never be acknowledged or become recoverable.
    client.leased_test_fail_commit();
    let result = client.submit_and_drain_leased_group(
        1,
        vec![fixture.batch(0)],
        &WriteTimeline::default(),
        2,
    );
    assert!(
        result.is_err(),
        "a frame whose commit record cannot be written is not acknowledged"
    );
    drop(client);
    // The coordinator's recovery reader now finds an epoch record, not none.
    let recovered = super::commit::CommitLedger::open(&path).expect("reopen the ledger");
    let record = recovered
        .durable(epoch)
        .expect("a witnessed-empty epoch must survive the crash");
    assert_eq!(record.epoch, epoch, "the record names this epoch");
    assert_eq!(
        (
            record.committed_end,
            record.frame_count,
            record.receipt_digest
        ),
        (start, 0, [0; 32]),
        "recovery is bounded at the extent start, so the uncommitted suffix is excluded"
    );
    // The reopened coordinator installs the ledger exactly as `remote_db::open`
    // does before any replay, and the bound it now serves is the empty epoch.
    let mut reopened = witness_client(&fixture);
    reopened
        .set_live_commit_ledger(&path)
        .expect("reopen the ledger on the recovering coordinator");
    assert_eq!(
        reopened.live_committed_end(epoch),
        Some(start),
        "the recovering coordinator bounds the replay at the witnessed-empty epoch"
    );
}

#[test]
fn a_window_one_synchronous_epoch_is_contiguous_without_per_frame_ledger_io() {
    // The parent's cost rule: window 1 has no gap to witness, so the epoch is
    // marked contiguous at install (one synced record per extent) and no
    // receipt pays a coordinator fdatasync.
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(1);
    let (_directory, path) = ledger(&mut client, "leased-witness-contiguous");
    let leased = client.lease_live_extent(1).expect("lease");
    let start = leased.extent.start;
    let epoch = leased.extent.segment.epoch;
    client.install_leased_extent(leased).expect("install");
    assert_eq!(
        client.leased_test_commit_mode(epoch),
        Some(super::commit::MODE_CONTIGUOUS),
        "window 1 at the synchronous tier is a contiguous epoch"
    );
    let before = std::fs::metadata(&path).expect("stat").len();
    let receipts = client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
        .expect("the frame is acknowledged");
    assert_eq!(receipts.len(), 1, "one batch was acknowledged");
    assert_eq!(
        std::fs::metadata(&path).expect("stat").len(),
        before,
        "no per-frame ledger record is appended for a contiguous epoch"
    );
    assert_eq!(
        client.leased_test_commit(epoch).map(|(end, _, _)| end),
        Some(start),
        "the install record is the whole ledger cost of the epoch"
    );
    assert_eq!(
        client.live_committed_end(epoch),
        None,
        "a contiguous epoch must never act as a byte cut"
    );
}

#[test]
fn a_contiguous_epoch_falls_back_to_the_legacy_bound_after_ledger_loss() {
    // Power-loss model: every byte of the ledger is gone. Nothing may then
    // exclude an acknowledged frame, so the recovery bound must be absent and
    // fall back to the legacy contiguous CRC-valid prefix (exercised by
    // `leased_tests::leased_window_crash_recovers_only_contiguous_prefix`).
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(1);
    let (_directory, path) = ledger(&mut client, "leased-witness-ledger-loss");
    let leased = client.lease_live_extent(1).expect("lease");
    let epoch = leased.extent.segment.epoch;
    client.install_leased_extent(leased).expect("install");
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
        .expect("the frame is acknowledged");
    drop(client);
    std::fs::remove_file(&path).expect("drop the ledger like a lost page cache");
    let mut recovered = witness_client(&fixture);
    recovered
        .set_live_commit_ledger(&path)
        .expect("reopen an empty ledger");
    assert_eq!(
        recovered.live_committed_end(epoch),
        None,
        "a lost ledger must never bound recovery; the legacy contiguous prefix applies"
    );
}

#[test]
fn group_commit_coalesces_two_releases_into_one_sync() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(4);
    let (_directory, _path) = ledger(&mut client, "leased-witness-group-commit");
    // Frame 2 is withheld so the second record can be handed off while the
    // first batch is still waiting to be drained.
    client.leased_test_hold_completions(&[2]);
    let start = client.leased_test_frontier().0;
    let syncs_before = client.leased_test_commit_syncs();
    client.leased_test_delay_commit_sync(50_000);
    let timeline = WriteTimeline::default();
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
            .expect("submit frame 1"),
        LeasedSubmit::Submitted(1)
    ));
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(1)], &timeline, 2, false, false)
            .expect("submit frame 2"),
        LeasedSubmit::Submitted(2)
    ));
    let mut released = Vec::new();
    // Reap both CQEs (frame 2 into the hold list) and hand off record 1.
    retire_writes(&mut client, &mut released);
    assert!(released.is_empty(), "the ack waits for the committed sync");
    client.leased_test_release_held();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while released.len() < 2 {
        assert!(
            Instant::now() < deadline,
            "both frames must be released after the batched sync"
        );
        client
            .progress_leased_flights(&mut released, None)
            .expect("observe the synced prefix");
        client
            .wait_leased_flights(false)
            .expect("wait for the committer");
    }
    assert_eq!(
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2],
        "both frames are released in order"
    );
    assert_eq!(
        client.leased_test_commit_syncs() - syncs_before,
        1,
        "two releases coalesced into one batched sync"
    );
    let (committed, count, _) = client.leased_test_commit(1).expect("a synced record");
    assert!(committed > start, "both frames are covered by the cut");
    assert_eq!(count, 2, "one record carries both receipts");
}

#[test]
fn a_sync_failure_fail_stops_without_acking() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(4);
    let (_directory, _path) = ledger(&mut client, "leased-witness-sync-failure");
    let leased = client.lease_live_extent(1).expect("lease");
    let start = leased.extent.start;
    let epoch = leased.extent.segment.epoch;
    client.install_leased_extent(leased).expect("install");
    client.leased_test_fail_commit_sync();
    let timeline = WriteTimeline::default();
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
            .expect("submit"),
        LeasedSubmit::Submitted(1)
    ));
    let mut released = Vec::new();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    let error = loop {
        match client.progress_leased_flights(&mut released, None) {
            Ok(()) => {
                assert!(
                    Instant::now() < deadline,
                    "a failed sync must fail the stream"
                );
                client.wait_leased_flights(false).expect("wait");
            }
            Err(error) => break error,
        }
    };
    assert!(
        error.to_string().contains("sync failed") || error.to_string().contains("sync"),
        "unexpected failure: {error}"
    );
    assert!(released.is_empty(), "a failed sync acknowledges nothing");
    assert_eq!(
        client.leased_test_commit(epoch).map(|(end, _, _)| end),
        Some(start),
        "the committed prefix never advances past the failed sync"
    );
}

/// A committer release must wake a wait that still has another flight
/// outstanding: the ring polls the same eventfd the committer writes, so the
/// release is not left to the clamp. Frame 2's completion is held, so no frame
/// CQE can end the wait after the write is reaped.
#[test]
fn a_committer_release_wakes_the_wait_behind_an_outstanding_flight() {
    use super::leased_wait_tests::WakeFd;

    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(4);
    let wake = WakeFd::new();
    client.set_worker_wake(wake.registration());
    let (_directory, _path) = ledger(&mut client, "leased-witness-committer-wake");
    let timeline = WriteTimeline::default();
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
            .expect("submit frame 1"),
        LeasedSubmit::Submitted(1)
    ));
    // Frame 1's write CQE is not held: reap it now, then hand its record to a
    // committer whose sync is delayed, so the release stays pending.
    client.leased_test_delay_commit_sync(200_000);
    let mut released = Vec::new();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client.leased_test_reaped_writes() == 0 {
        assert!(Instant::now() < deadline, "frame 1 posted no write CQE");
        client
            .wait_leased_flights(true)
            .expect("wait for frame 1's write");
        client
            .progress_leased_flights(&mut released, None)
            .expect("reap frame 1's write");
    }
    assert!(
        released.is_empty(),
        "frame 1 released before its commit: {:?}",
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>()
    );
    // Frame 2's completion is held, so a flight is outstanding while the
    // committer finishes frame 1's record.
    client.leased_test_hold_completions(&[2]);
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(1)], &timeline, 2, true, false)
            .expect("submit frame 2"),
        LeasedSubmit::Submitted(2)
    ));
    let wake_cqes_before = client
        .live_writer
        .as_ref()
        .expect("a bound leased queue")
        .io
        .wake_poll_completions();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    // Frame 2's CQE is reaped into the hold list; after that only the
    // committer's signal can make the release progress.
    while released.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the committer release did not wake the wait"
        );
        client
            .wait_leased_flights(true)
            .expect("wait for the commit");
        client
            .progress_leased_flights(&mut released, None)
            .expect("observe the commit");
    }
    assert_eq!(
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1],
        "the committed release differs"
    );
    // The committer publishes before it notifies, so a pass can observe the
    // release before reaping the wake CQE. Wait for the wake CQE itself, still
    // bounded by the progress deadline.
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client
        .live_writer
        .as_ref()
        .expect("a bound leased queue")
        .io
        .wake_poll_completions()
        == wake_cqes_before
    {
        assert!(
            Instant::now() < deadline,
            "the committer's wake CQE was not reaped"
        );
        client
            .wait_leased_flights(true)
            .expect("wait for the committer wake");
        client
            .progress_leased_flights(&mut released, None)
            .expect("reap the committer wake");
    }
    let wake_cqes = client
        .live_writer
        .as_ref()
        .expect("a bound leased queue")
        .io
        .wake_poll_completions();
    assert!(
        wake_cqes > wake_cqes_before,
        "the committer's write did not post a ring wake CQE"
    );
    assert_eq!(
        wake.take(),
        None,
        "the committer wake handler did not drain the eventfd once"
    );
    // Reap frame 2 into the hold list, then release both in prefix order.
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client.leased_test_reaped_writes() < 2 {
        assert!(Instant::now() < deadline, "frame 2 posted no write CQE");
        client
            .wait_leased_flights(true)
            .expect("wait for frame 2's write");
        client
            .progress_leased_flights(&mut released, None)
            .expect("reap frame 2's write");
    }
    client.leased_test_release_held();
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while released.len() < 2 {
        assert!(Instant::now() < deadline, "frame 2 did not release");
        client
            .wait_leased_flights(true)
            .expect("wait for frame 2's release");
        client
            .progress_leased_flights(&mut released, None)
            .expect("release frame 2");
    }
    assert_eq!(
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2],
        "the committed prefix differs"
    );
    client.clear_worker_wake();
}

#[test]
fn shutdown_drains_the_pending_commit() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(4);
    let (_directory, path) = ledger(&mut client, "leased-witness-shutdown");
    let leased = client.lease_live_extent(1).expect("lease");
    let epoch = leased.extent.segment.epoch;
    client.install_leased_extent(leased).expect("install");
    client.leased_test_delay_commit_sync(20_000);
    let timeline = WriteTimeline::default();
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
            .expect("submit"),
        LeasedSubmit::Submitted(1)
    ));
    let mut released = Vec::new();
    retire_writes(&mut client, &mut released);
    // Drop while the record is still pending in the committer: shutdown must
    // drain and sync it, so recovery sees the committed prefix.
    drop(client);
    let recovered = super::commit::CommitLedger::open(&path).expect("reopen");
    let record = recovered.durable(epoch).expect("the drained record");
    assert!(
        record.committed_end > 0,
        "shutdown drained and synced the pending record"
    );
}

#[test]
fn a_hung_committer_tears_down_within_the_bounded_wait_and_reports_failed() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    let (_directory, _path) = ledger(&mut client, "leased-witness-hung-shutdown");
    let leased = client.lease_live_extent(1).expect("lease");
    client.install_leased_extent(leased).expect("install");
    // The committer will not report done for 2 s; shutdown waits 50 ms.
    client.leased_test_hold_commit_shutdown(2_000, 50);
    let started = Instant::now();
    let failure = client
        .leased_test_shutdown_commit()
        .expect("a timed-out shutdown must report the stream failed");
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(1),
        "teardown must stay bounded: {elapsed:?}"
    );
    assert!(
        failure.contains("shutdown wait"),
        "unexpected failure: {failure}"
    );
}

#[test]
fn a_file_backed_successor_extent_keeps_using_the_committer() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(4);
    let (_directory, path) = ledger(&mut client, "leased-witness-successor");
    let timeline = WriteTimeline::default();
    let start = client.leased_test_frontier().0;
    let mut switched = false;
    let mut records_before = 0;
    for sequence in 0..8 {
        records_before = client.leased_test_commit_records();
        client
            .submit_and_drain_leased_group(1, vec![fixture.batch(sequence)], &timeline, 2)
            .expect("the frame is committed");
        let (extent_start, ..) = client.leased_test_extent_ends().expect("an extent");
        if extent_start > start {
            switched = true;
            break;
        }
    }
    assert!(
        switched,
        "the extent must switch to exercise a successor install"
    );
    // The switching submission hands two records to the committer: the
    // successor's install record and that frame's commit record. Falling into
    // the local branch would hand only the frame record, because the
    // committer's ledger is volatile after the first install.
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client.leased_test_commit_records() < records_before + 2 {
        assert!(
            Instant::now() < deadline,
            "the successor install record must be handed to the committer"
        );
        std::thread::park_timeout(std::time::Duration::from_millis(1));
    }
    let before = std::fs::metadata(&path).expect("stat").len();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(8)], &timeline, 2)
        .expect("a frame in the successor extent");
    assert!(
        std::fs::metadata(&path).expect("stat").len() > before,
        "the committer still owns the file, so witness records keep landing"
    );
}

#[test]
fn a_record_sent_during_the_prepark_spin_avoids_the_park() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = witness_writer(&fixture);
    client.leased_test_set_window(4);
    let (_directory, _path) = ledger(&mut client, "leased-witness-prepark");
    let leased = client.lease_live_extent(1).expect("lease");
    client.install_leased_extent(leased).expect("install");
    // Widen the spin so the second record can be sent while the committer is
    // between batches (the production spin is 1 us).
    client.leased_test_set_commit_spin(100_000);
    let timeline = WriteTimeline::default();
    let mut released = Vec::new();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2)
        .expect("the first frame is acknowledged");
    let parks = client.leased_test_commit_parks();
    let spins = client.leased_test_commit_spin_hits();
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(1)], &timeline, 2, true, false)
            .expect("submit the second frame"),
        LeasedSubmit::Submitted(2)
    ));
    client
        .progress_leased_flights(&mut released, None)
        .expect("hand the second record off during the spin");
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client.leased_test_commit_spin_hits() == spins {
        assert!(
            Instant::now() < deadline,
            "a record sent inside the pre-park spin must be picked up by it"
        );
        client.wait_leased_flights(false).expect("wait");
        client
            .progress_leased_flights(&mut released, None)
            .expect("observe the spin pickup");
        std::thread::park_timeout(std::time::Duration::from_millis(1));
    }
    assert_eq!(
        client.leased_test_commit_parks(),
        parks,
        "the spun record must not cost a park"
    );
    // An idle committer still parks: shrink the spin and wait for the next
    // record's blocking receive.
    client.leased_test_set_commit_spin(0);
    let deadline = Instant::now() + WITNESS_PROGRESS_DEADLINE;
    while client.leased_test_commit_parks() == parks {
        assert!(
            Instant::now() < deadline,
            "an idle committer must fall through to the blocking receive"
        );
        std::thread::park_timeout(std::time::Duration::from_millis(1));
    }
}
