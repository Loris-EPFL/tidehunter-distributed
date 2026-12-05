//! The leased write-worker wait: a flight blocks in the ring enter for its
//! CQE or a polled work wake, and the ppoll fallback drains the wake only when
//! `poll` reported it readable.

use super::leased_tests::Fixture;
use super::leased_wake_readable;
use super::{LEASED_WAIT_CLAMP, LEASED_WAIT_SPIN_BUDGET, leased_write_span_ewma};
use crate::distributed::durability::DurabilityTier;
use crate::distributed::tcp::{Client, LeasedSubmit};
use crate::distributed::write_timeline::WriteTimeline;
use std::time::{Duration, Instant};

/// One eventfd the test owns, signals and reads. The worker registers it as
/// the completion wake, so a read by the worker drains it.
pub(super) struct WakeFd(pub(super) libc::c_int);

impl WakeFd {
    pub(super) fn new() -> Self {
        // SAFETY: eventfd takes two integers and returns a new descriptor.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        assert!(
            fd >= 0,
            "the test eventfd opened: {}",
            std::io::Error::last_os_error()
        );
        Self(fd)
    }

    pub(super) fn registration(&self) -> std::os::fd::RawFd {
        self.0
    }

    pub(super) fn signal(&self) {
        let value = 1u64;
        // SAFETY: value is readable for eight bytes and the descriptor is open.
        let written = unsafe { libc::write(self.0, (&value as *const u64).cast(), 8) };
        assert_eq!(written, 8, "the test signalled the wake descriptor");
    }

    /// The counter, or `None` when the descriptor is empty.
    pub(super) fn take(&self) -> Option<u64> {
        let mut value = 0u64;
        // SAFETY: value is writable for eight bytes and the descriptor is open.
        let read = unsafe { libc::read(self.0, (&mut value as *mut u64).cast(), 8) };
        if read < 0 {
            let error = std::io::Error::last_os_error();
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::WouldBlock,
                "the test read the wake descriptor: {error}"
            );
            None
        } else {
            Some(value)
        }
    }
}

impl Drop for WakeFd {
    fn drop(&mut self) {
        // SAFETY: the descriptor is open once and closed once.
        unsafe { libc::close(self.0) };
    }
}

fn submitted_writes(client: &Client) -> u64 {
    client
        .live_writer
        .as_ref()
        .expect("a bound leased queue")
        .io
        .stats()
        .submissions
}

/// A `poll` timeout and an interrupt report no readable event, so they must
/// not spend a read syscall on the wake descriptor.
#[test]
fn leased_wake_read_requires_poll_to_report_readable() {
    assert!(
        !leased_wake_readable(0, 0),
        "a poll timeout reported the wake descriptor readable"
    );
    assert!(
        !leased_wake_readable(0, libc::POLLIN),
        "a poll result of zero reported the wake descriptor readable"
    );
    assert!(
        !leased_wake_readable(-1, 0),
        "an interrupted poll reported the wake descriptor readable"
    );
    assert!(
        leased_wake_readable(1, libc::POLLIN),
        "a readable poll did not report the wake descriptor readable"
    );
    assert!(
        leased_wake_readable(1, libc::POLLIN | libc::POLLERR),
        "a readable event with an error flag did not report the descriptor readable"
    );
    assert!(
        !leased_wake_readable(1, libc::POLLNVAL),
        "an invalid descriptor reported the wake descriptor readable"
    );
    assert!(
        !leased_wake_readable(1, libc::POLLERR | libc::POLLHUP),
        "an error event without POLLIN reported the wake descriptor readable"
    );
}

/// A posted CQE ends the wait without a park and without a wake-descriptor
/// read: the parked path is the slow path, not the first choice. The
/// expected-completion gate needs history, so the test harvests one frame
/// before it checks the spin on the next.
#[test]
fn leased_wait_spin_harvests_a_posted_completion_without_park_or_drain() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    assert!(
        client.live_leased.worker_wake_registered,
        "the fixture queue did not register the wake descriptor"
    );
    // Frame 1 teaches the gate: its completion sets the span estimate.
    submit_until_ring_ready(&mut client, &fixture, 0);
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    released.clear();
    // Frame 2: its CQE is posted before the wait, so the elapsed span is the
    // measured one and the spin can claim it. The wait must not park.
    submit_until_ring_ready(&mut client, &fixture, 1);
    // Make the oldest flight's measured span meet the prediction, so this
    // check does not depend on the two frames taking the same time.
    let span = client
        .live_leased
        .leased_write_span_ewma_ns
        .expect("frame 1 set the span estimate");
    client
        .live_leased
        .slots
        .at_mut(0)
        .expect("frame 2 owns a slot")
        .submitted_at = Instant::now() - Duration::from_nanos(span);
    wake.signal();
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits, 1,
        "the spin did not claim the posted completion"
    );
    assert_eq!(
        counts.leased_worker_waits, 0,
        "a posted completion still parked the worker"
    );
    assert!(
        wake.take().is_some(),
        "the spin path drained the wake descriptor"
    );
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    assert_eq!(released[0].0, 2, "the released frame differs");
    client.clear_worker_wake();
}

/// A producer's wake ends a wait that has a flight outstanding: the ring poll
/// posts a wake CQE, so the wait returns before the clamp. Frame 1 stays held,
/// and the frame submitted next is entered before frame 1's CQE is released.
#[test]
fn leased_wait_wake_poll_wakes_a_held_flight() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[1]);
    client.set_worker_wake(wake.registration());
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(1)
        ),
        "the fixture frame was not submitted"
    );
    // Reap the CQE into the held slot: the frame stays open and the ring is
    // empty, which is the state that has to block. Progress repeats until the
    // queue reports the write reaped, because the kernel posts the CQE after
    // the entering syscall returns.
    let mut released = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while client.leased_test_reaped_writes() == 0 {
        assert!(
            Instant::now() < deadline,
            "the fixture ring posted no write CQE"
        );
        client
            .progress_leased_flights(&mut released, None)
            .expect("a held completion is not an error");
        assert!(released.is_empty(), "a held completion released its frame");
    }
    // A producer writes the same eventfd the ring polls. Skip the spin so the
    // enter itself has to claim the wake CQE.
    client.leased_test_skip_wait_spin(true);
    wake.signal();
    let started = Instant::now();
    client
        .wait_leased_flights(true)
        .expect("a wake CQE ends a flight wait");
    let waited = started.elapsed();
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits, 0,
        "the skipped spin claimed a completion"
    );
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the flight wait was not counted"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, 0,
        "the wake CQE ended the wait, not the timeout clamp"
    );
    assert_eq!(
        counts.leased_worker_wait_polls, 0,
        "a flight wait polled the work wake instead of entering the ring"
    );
    assert!(
        waited <= LEASED_WAIT_CLAMP.saturating_mul(50),
        "one flight wait took {waited:?}, past its {:?} outer bound",
        LEASED_WAIT_CLAMP
    );
    // Progress consumes the wake CQE, drains the eventfd once and re-arms the
    // poll; the held frame still owns its slot.
    client
        .progress_leased_flights(&mut released, None)
        .expect("the wake CQE is not a frame completion");
    assert!(released.is_empty(), "the held frame released early");
    assert_eq!(
        client
            .live_writer
            .as_ref()
            .expect("a bound leased queue")
            .io
            .wake_poll_completions(),
        1,
        "the wake CQE was not reaped exactly once"
    );
    assert_eq!(
        wake.take(),
        None,
        "the wake handler did not drain the eventfd once"
    );
    // New work is entered while frame 1 is still unreleased. Release is
    // prefix-ordered, so observe the enter before releasing frame 1.
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![fixture.batch(1)], &timeline, 2, true, false)
                .expect("the fixture submits a second frame"),
            LeasedSubmit::Submitted(2)
        ),
        "the window had room for the new frame"
    );
    let entered = submitted_writes(&client);
    client
        .wait_leased_flights(true)
        .expect("the new frame's wait is not an error");
    assert_eq!(
        submitted_writes(&client) - entered,
        1,
        "the new frame was not submitted after the bounded wait"
    );
    client.leased_test_release_held();
    let deadline = Instant::now() + Duration::from_secs(5);
    while released.len() < 2 {
        assert!(
            Instant::now() < deadline,
            "the released frames did not both drain"
        );
        client
            .wait_leased_flights(true)
            .expect("the pair's wait is not an error");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the pair drains in prefix order");
    }
    assert_eq!(
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2],
        "the released prefix differs"
    );
    client.clear_worker_wake();
}

/// A flight wait enters the ring for a completion the kernel delivers, and the
/// CQE ends it without a poll slice. The queued SQE reaches the ring before the
/// enter, so no frame can wait for a submission that never started.
#[test]
fn leased_wait_kernel_completion_ends_the_authoritative_wait() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    assert!(
        client.live_leased.worker_wake_registered,
        "the fixture queue did not register the wake descriptor"
    );
    let timeline = WriteTimeline::default();
    let frames = 16u64;
    for sequence in 0..frames {
        assert!(
            matches!(
                client
                    .submit_leased_group(
                        1,
                        vec![fixture.batch(sequence)],
                        &timeline,
                        2,
                        true,
                        false
                    )
                    .expect("the fixture submits one frame"),
                LeasedSubmit::Submitted(_)
            ),
            "an idle window deferred frame {sequence}"
        );
        let entered = submitted_writes(&client);
        let mut released = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while released.is_empty() {
            assert!(
                Instant::now() < deadline,
                "frame {sequence} released no reply"
            );
            client
                .wait_leased_flights(true)
                .expect("the wait is not an error");
            client
                .progress_leased_flights(&mut released, None)
                .expect("the entered write completes");
        }
        assert_eq!(
            released.len(),
            1,
            "frame {sequence} released {} replies",
            released.len()
        );
        assert_eq!(
            submitted_writes(&client) - entered,
            1,
            "the wait of frame {sequence} did not enter its queued write first"
        );
    }
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_wait_polls, 0,
        "{frames} flight waits polled the work wake; the ring enter must claim every CQE"
    );
    assert_eq!(
        client.leased_test_wake_pollins(),
        0,
        "{frames} flight waits read the work wake, which only a wait with no flight may do"
    );
    client
        .close_leased_extent(&mut Vec::new(), None)
        .expect("close");
    client.clear_worker_wake();
}

/// Submit frame `sequence` on the fixture queue without entering its SQE.
fn submit_frame(client: &mut Client, from: &Fixture, sequence: u64) {
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![from.batch(sequence)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(_)
        ),
        "the fixture frame was deferred, so no CQE can post"
    );
}

/// Enter the queued SQE without waiting and return once the kernel posts its
/// CQE. The caller keeps the ring entry: nothing harvests it.
fn await_ring_completion(client: &mut Client) {
    client
        .live_writer
        .as_mut()
        .expect("a bound leased queue")
        .io
        .wait(Duration::ZERO)
        .expect("a zero-timeout enter is not an error");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !client
        .live_writer
        .as_mut()
        .expect("a bound leased queue")
        .io
        .completion_ready()
    {
        assert!(
            Instant::now() < deadline,
            "the fixture ring posted no write CQE"
        );
        std::hint::spin_loop();
    }
}

/// Submit one frame on the fixture queue and return once its kernel CQE is
/// posted in the ring. The caller keeps the ring entry: nothing harvests it.
fn submit_until_ring_ready(client: &mut Client, from: &Fixture, sequence: u64) {
    submit_frame(client, from, sequence);
    await_ring_completion(client);
}

/// A completion already in the ring ends the authoritative wait without one
/// poll syscall, even when the work wake is empty. This is the state the old
/// single poll paid the whole 1 ms clamp for.
#[test]
fn leased_wait_ring_check_ends_the_wait_before_any_poll() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    submit_until_ring_ready(&mut client, &fixture, 0);
    // The wake is silent: no producer wrote it and the kernel no longer
    // signals it for CQEs, so the frame CQE is the only completion.
    assert_eq!(wake.take(), None, "the fixture signalled the work wake");
    client.leased_test_skip_wait_spin(true);
    let before = fixture.metrics.snapshot().counts;
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits, 0,
        "the pre-park spin was skipped, so the ring enter found the CQE"
    );
    assert_eq!(
        counts.leased_worker_waits - before.leased_worker_waits,
        1,
        "the wait was not counted exactly once"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, before.leased_worker_wait_timeouts,
        "the ring enter claimed the posted CQE, which is a completion and not a timeout"
    );
    assert_eq!(
        counts.leased_worker_wait_polls - before.leased_worker_wait_polls,
        0,
        "the authoritative wait spent a poll syscall"
    );
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    client.clear_worker_wake();
}

/// With no completion outstanding, a committer release is a work wait. When
/// the ring cannot watch the wake, the fallback polls the descriptor and the
/// committer's write ends it. The ring stays empty, so only the poll can.
#[test]
fn leased_wait_work_wait_falls_back_to_the_wake_poll() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    // Bind the leased queue first: the wake registration and the fallback
    // below act on its ring, and the fixture has no live writer before the
    // first accepted frame.
    let timeline = WriteTimeline::default();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2)
        .expect("the fixture binds the leased queue");
    client.set_worker_wake(wake.registration());
    let directory = tempdir::TempDir::new("leased-work-wait").expect("a unique ledger directory");
    let ledger = super::commit::CommitLedger::open(&directory.path().join("commit.log"))
        .expect("the commit ledger opens");
    client.live_leased.committer = Some(
        super::committer::CommitCommitter::start(ledger, Some(wake.registration()))
            .expect("the committer starts"),
    );
    // Make the ring refuse the wake poll, as an unsupported kernel does. The
    // fallback registers the completion eventfd for the poll below.
    client
        .live_writer
        .as_mut()
        .expect("a bound leased queue")
        .io
        .force_ppoll_fallback();
    // One record makes the committer append, sync and signal the work wake.
    client
        .live_leased
        .committer
        .as_ref()
        .expect("a committer")
        .try_commit(super::commit::CommitRecord {
            mode: super::commit::MODE_WITNESS,
            epoch: 1,
            token: [1; 16],
            committed_end: 4096,
            frame_count: 1,
            receipt_digest: [2; 32],
        })
        .expect("the committer queue has room");
    let deadline = Instant::now() + Duration::from_secs(5);
    while client.leased_test_wake_pollins() == 0 {
        assert!(
            Instant::now() < deadline,
            "the committer never signalled the work wake"
        );
        client
            .wait_leased_flights(true)
            .expect("a work wait without a flight is not an error");
    }
    let counts = fixture.metrics.snapshot().counts;
    assert!(
        counts.leased_worker_waits >= 1,
        "the work wait was not counted"
    );
    assert!(
        counts.leased_worker_wait_polls >= 1,
        "the fallback wait did not poll the work wake"
    );
    assert!(
        client.leased_test_wake_pollins() > 0,
        "the committer's write did not report readable"
    );
    client.clear_worker_wake();
}

/// One flight wait call covers at most the clamp window, while the flight
/// deadline that the caller repeats against stays in place.
#[test]
fn leased_wait_clamp_bounds_one_flight_call() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[1]);
    client.set_worker_wake(wake.registration());
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(1)
        ),
        "the fixture frame was deferred"
    );
    let mut released = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while client.leased_test_reaped_writes() == 0 {
        assert!(
            Instant::now() < deadline,
            "the fixture ring posted no write CQE"
        );
        client
            .progress_leased_flights(&mut released, None)
            .expect("a held completion is not an error");
    }
    // The wake stays silent: the kernel no longer signals it for a frame CQE,
    // so the wait below enters an empty ring and stops at the clamp.
    assert_eq!(wake.take(), None, "the fixture signalled the work wake");
    let started = Instant::now();
    client
        .wait_leased_flights(true)
        .expect("a wait without a completion is not an error");
    let waited = started.elapsed();
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the wait was not counted exactly once"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, 1,
        "no completion arrived, which is the timeout class"
    );
    assert_eq!(
        counts.leased_worker_wait_polls, 0,
        "a flight wait polled the work wake instead of entering the ring"
    );
    assert!(
        waited <= LEASED_WAIT_CLAMP.saturating_mul(50),
        "one flight wait took {waited:?}, past its {:?} clamp bound",
        LEASED_WAIT_CLAMP
    );
    assert!(
        !client.live_leased.slots.is_empty(),
        "a held completion released a frame before the caller progressed"
    );
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, None)
        .expect("the released completion drains");
    assert_eq!(released.len(), 1, "the held write released no frame");
    client.clear_worker_wake();
}

/// A completion that posts during the ring enter is harvested without a poll
/// slice, even though the kernel's wake went to a descriptor the wait never
/// reads. The frame is synced (synchronous tier), so the CQE can post after
/// one clamp; the test repeats the bounded wait until the frame is released
/// and asserts that no wait in the loop polled.
#[test]
fn leased_wait_ring_harvests_a_synced_completion_without_polls() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 32768);
    let registered = WakeFd::new();
    let inert = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(registered.registration());
    // A work wait would poll `worker_wake`. Point it at the inert descriptor
    // while the ring keeps the registered one: a flight wait must still end
    // without touching either descriptor.
    client.live_leased.worker_wake = Some(inert.registration());
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(1)
        ),
        "the fixture frame was deferred"
    );
    let before = fixture.metrics.snapshot().counts;
    let mut released = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while released.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the synced write released no frame"
        );
        client
            .wait_leased_flights(true)
            .expect("the authoritative wait is not an error");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the synced completion is delivered");
    }
    let counts = fixture.metrics.snapshot().counts;
    assert!(
        counts.leased_worker_waits > before.leased_worker_waits,
        "no wait was counted for the synced write"
    );
    assert_eq!(
        counts.leased_worker_wait_polls, before.leased_worker_wait_polls,
        "an authoritative wait spent a poll syscall"
    );
    assert_eq!(inert.take(), None, "a wait polled the inert descriptor");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    client.clear_worker_wake();
}

/// A wait that starts past its flight deadline enters the ring with a zero
/// timeout and spends no poll slice, and one that starts before it stops at
/// the deadline instead of a fresh clamp window.
#[test]
fn leased_wait_deadline_expiry_returns_without_a_poll() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[1]);
    client.set_worker_wake(wake.registration());
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(1)
        ),
        "the fixture frame was deferred"
    );
    let mut released = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while client.leased_test_reaped_writes() == 0 {
        assert!(
            Instant::now() < deadline,
            "the fixture ring posted no write CQE"
        );
        client
            .progress_leased_flights(&mut released, None)
            .expect("a held completion is not an error");
    }
    // The wake is silent, so the held frame's completion is the only CQE that
    // ever existed; the waits below must time out at the deadline.
    assert_eq!(wake.take(), None, "the fixture signalled the work wake");
    // Pin the flight deadline: the second call must stop at it, not at a
    // fresh clamp window, and a call past it must spend no slice.
    client.live_leased.slots.at_mut(0).unwrap().deadline =
        Instant::now() + Duration::from_millis(2);
    client
        .wait_leased_flights(true)
        .expect("the first window is not an error");
    let first = fixture.metrics.snapshot().counts;
    assert_eq!(
        first.leased_worker_wait_polls, 0,
        "the first window polled the work wake instead of entering the ring"
    );
    client
        .wait_leased_flights(true)
        .expect("the second window is not an error");
    let second = fixture.metrics.snapshot().counts;
    assert!(
        second.leased_worker_waits == first.leased_worker_waits + 1,
        "the second window was not counted"
    );
    // Floor after two completed waits, so the deadline has certainly passed.
    std::thread::sleep(Duration::from_millis(3));
    let before = fixture.metrics.snapshot().counts;
    client
        .wait_leased_flights(true)
        .expect("a wait past its deadline is not an error");
    let after = fixture.metrics.snapshot().counts;
    assert_eq!(
        after.leased_worker_waits,
        before.leased_worker_waits + 1,
        "the expired wait was not counted"
    );
    assert_eq!(
        after.leased_worker_wait_timeouts,
        before.leased_worker_wait_timeouts + 1,
        "the expired wait ended without a readable wake"
    );
    assert_eq!(
        after.leased_worker_wait_polls, before.leased_worker_wait_polls,
        "a wait past its flight deadline spent a poll slice"
    );
    client.leased_test_release_held();
    assert!(
        client.progress_leased_flights(&mut released, None).is_err(),
        "an expired flight must reach the deadline verdict"
    );
    client.clear_worker_wake();
}

/// One sample of the span estimate moves it by an eighth of the distance.
#[test]
fn leased_write_span_ewma_moves_an_eighth_toward_the_sample() {
    assert_eq!(
        leased_write_span_ewma(None, 40_000),
        40_000,
        "the first sample must become the estimate"
    );
    assert_eq!(
        leased_write_span_ewma(Some(40_000), 48_000),
        41_000,
        "a slower sample must raise the estimate by one eighth of the gap"
    );
    assert_eq!(
        leased_write_span_ewma(Some(40_000), 32_000),
        39_000,
        "a faster sample must lower the estimate by one eighth of the gap"
    );
    assert_eq!(
        leased_write_span_ewma(Some(40_000), 40_007),
        40_000,
        "a gap below the eighth step must not move the estimate"
    );
}

/// A long span estimate puts the completion far outside the spin budget, so a
/// fresh flight's wait enters the ring instead of spinning. The gate counts
/// the skip and stays off for every repeat of the wait.
#[test]
fn leased_wait_skips_the_spin_when_the_completion_is_outside_the_budget() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    // Ten seconds of history: no fixture write lands inside the 4 us spin.
    client.leased_test_seed_write_span(Some(10_000_000_000));
    submit_frame(&mut client, &fixture, 0);
    // The SQE is still queued, so the elapsed span is far below the estimate.
    let before = fixture.metrics.snapshot().counts;
    let mut released = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while released.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the entered frame released no reply"
        );
        client
            .wait_leased_flights(true)
            .expect("the wait is not an error");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the entered frame completes");
    }
    let counts = fixture.metrics.snapshot().counts;
    assert!(
        counts.leased_worker_spin_skips > before.leased_worker_spin_skips,
        "the gate did not turn the spin off: {} skips, {} before, for a completion ten seconds away",
        counts.leased_worker_spin_skips,
        before.leased_worker_spin_skips
    );
    assert_eq!(
        counts.leased_worker_spin_hits, before.leased_worker_spin_hits,
        "the wait spun for a completion outside its budget"
    );
    assert!(
        counts.leased_worker_waits > before.leased_worker_waits,
        "the skipped spin did not enter the ring: {} waits, {} before",
        counts.leased_worker_waits,
        before.leased_worker_waits
    );
    assert_eq!(released.len(), 1, "the entered frame released no reply");
    client.clear_worker_wake();
}

/// A posted completion whose oldest flight is at its predicted span ends the
/// wait in the spin: the gate keeps the cheap win.
#[test]
fn leased_wait_spins_when_the_oldest_flight_is_near_its_completion() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    let span = 1_000_000u64;
    client.leased_test_seed_write_span(Some(span));
    submit_until_ring_ready(&mut client, &fixture, 0);
    // The CQE is posted. Move the flight's start one half budget short of the
    // estimate: the completion is due now, so the spin must run.
    let elapsed = span - LEASED_WAIT_SPIN_BUDGET.as_nanos() as u64 / 2;
    client
        .live_leased
        .slots
        .at_mut(0)
        .expect("the submitted frame owns a slot")
        .submitted_at = Instant::now() - Duration::from_nanos(elapsed);
    wake.signal();
    let before = fixture.metrics.snapshot().counts;
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits,
        before.leased_worker_spin_hits + 1,
        "the gate refused the spin for a completion inside its budget"
    );
    assert_eq!(
        counts.leased_worker_waits, before.leased_worker_waits,
        "the spin did not end the wait before it parked"
    );
    assert_eq!(
        counts.leased_worker_spin_skips, before.leased_worker_spin_skips,
        "the gate counted a skip for a wait it let spin"
    );
    assert!(
        wake.take().is_some(),
        "the spin path drained the wake descriptor"
    );
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    client.clear_worker_wake();
}

/// A pending SQE reaches the kernel before the spin. The spin claims an older
/// frame's posted CQE and returns at once, so without the submit-first step
/// the new frame would stay unsubmitted until the next progress pass.
#[test]
fn leased_wait_submits_a_pending_sqe_before_the_spin() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    // Frame 1 is entered and its CQE stays posted, unharvested.
    submit_until_ring_ready(&mut client, &fixture, 0);
    // One nanosecond of history puts every elapsed span inside the budget.
    client.leased_test_seed_write_span(Some(1));
    // Frame 2 is sealed but its SQE is still queued.
    submit_frame(&mut client, &fixture, 1);
    let entered = submitted_writes(&client);
    assert_eq!(entered, 1, "only frame 1 had been entered");
    let before = fixture.metrics.snapshot().counts;
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits,
        before.leased_worker_spin_hits + 1,
        "the spin did not claim frame 1's posted completion"
    );
    assert_eq!(
        submitted_writes(&client),
        entered + 1,
        "the queued SQE was not entered before the spin"
    );
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released, None)
        .expect("both frames drain in reservation order");
    assert_eq!(
        released.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2],
        "the released prefix differs"
    );
    client.clear_worker_wake();
}

/// With no measured span the gate has nothing to predict, so the first wait
/// enters the ring instead of spinning.
#[test]
fn leased_wait_first_wait_without_history_does_not_spin() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    submit_until_ring_ready(&mut client, &fixture, 0);
    assert_eq!(
        client.live_leased.leased_write_span_ewma_ns, None,
        "the fixture produced a span estimate before the first wait"
    );
    let before = fixture.metrics.snapshot().counts;
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits, before.leased_worker_spin_hits,
        "the first wait with no history spun"
    );
    assert_eq!(
        counts.leased_worker_spin_skips,
        before.leased_worker_spin_skips + 1,
        "the no-history gate was not counted as a skip"
    );
    assert_eq!(
        counts.leased_worker_waits,
        before.leased_worker_waits + 1,
        "the ring enter did not claim the posted completion"
    );
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    client.clear_worker_wake();
}
