//! The leased write-worker wait: spin before a park, and drain the wake
//! descriptor only when `poll` reported it readable.

use super::leased_tests::Fixture;
use super::leased_wake_readable;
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
/// read: the parked path is the slow path, not the first choice.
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
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(1)
        ),
        "the fixture frame was not submitted with the first flight id"
    );
    // Enter the queued SQE without waiting, then let the kernel post its CQE.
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
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    assert_eq!(released[0].0, 1, "the released frame differs");
    client.clear_worker_wake();
}

/// An empty ring parks, an armed wake ends the park without a timeout, and the
/// wait drains that wake.
///
/// The test arms the wake itself. The kernel arms the same descriptor when a
/// CQE posts, so this is the signal the parked worker receives; the test does
/// not depend on the timing of the CQE behind the held completion.
#[test]
fn leased_wait_parks_on_the_completion_wake_and_drains_it() {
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
        "the fixture frame was not submitted with the first flight id"
    );
    // Reap the CQE into the held slot: the frame stays open and the ring is
    // empty, which is the state that has to park. Progress repeats until the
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
    wake.signal();
    client
        .wait_leased_flights(true)
        .expect("the armed wake ends the park");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits, 0,
        "the spin claimed a completion the ring no longer held"
    );
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the parked wait was not counted"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, 0,
        "the armed wake did not end the park"
    );
    assert_eq!(wake.take(), None, "the parked wait left the wake undrained");
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, None)
        .expect("the released completion drains");
    assert_eq!(released.len(), 1, "the held write released no frame");
    assert_eq!(released[0].0, 1, "the released frame differs");
    client.clear_worker_wake();
}

/// A park waits for a completion the kernel can deliver, and the kernel's own
/// wake ends it. The queued SQE reaches the ring before the park, and at least
/// one park on the registered descriptor returns `POLLIN`. The test never
/// signals the descriptor, and the `POLLIN` count is separate from the wait
/// counters, so neither the ring-wait fallback nor an interrupt can satisfy it.
#[test]
fn leased_wait_kernel_completion_ends_the_park() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    assert!(
        client.live_leased.worker_wake_registered,
        "the fixture queue did not register the wake descriptor, so the park would take the fallback"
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
            "the park of frame {sequence} did not enter its queued write first"
        );
    }
    let pollin = client.leased_test_wake_pollins();
    assert!(
        pollin > 0,
        "{frames} frames completed, and no registered wake reported POLLIN: every park took the fallback, a timeout or an interrupt"
    );
    client
        .close_leased_extent(&mut Vec::new(), None)
        .expect("close");
    client.clear_worker_wake();
}

/// Submit one frame on the fixture queue and return once its kernel CQE is
/// posted in the ring. The caller keeps the ring entry: nothing harvests it.
fn submit_until_ring_ready(client: &mut Client, from: &Fixture) {
    let timeline = WriteTimeline::default();
    assert!(
        matches!(
            client
                .submit_leased_group(1, vec![from.batch(0)], &timeline, 2, true, false)
                .expect("the fixture submits one frame"),
            LeasedSubmit::Submitted(_)
        ),
        "the fixture frame was deferred, so no CQE can post"
    );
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

/// A completion already in the ring ends the wait without one poll syscall,
/// even when the wake descriptor is empty. This is the state the old single
/// poll paid the whole 1 ms clamp for.
#[test]
fn leased_wait_ring_check_ends_the_wait_before_any_poll() {
    let fixture = Fixture::new(DurabilityTier::Native, 32768);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    submit_until_ring_ready(&mut client, &fixture);
    // Drain the signal the CQE posted, so `poll` would block on this
    // descriptor: the ring, not the wake, is what ends the wait.
    assert!(
        wake.take().is_some(),
        "the posted CQE did not signal the registered wake"
    );
    client.leased_test_skip_wait_spin(true);
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_spin_hits, 0,
        "the pre-park spin was skipped, so the ring check inside the poll loop found the CQE"
    );
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the wait was not counted exactly once"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, 1,
        "the wait ended without a readable wake, which is the timeout class"
    );
    assert_eq!(
        counts.leased_worker_wait_polls, 0,
        "the ring check had to spend a poll syscall"
    );
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    client.clear_worker_wake();
}

/// A wake that arrives while the loop polls ends the wait in that slice, and
/// the slices spent are counted.
#[test]
fn leased_wait_wake_inside_a_slice_ends_the_wait() {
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
    // Reap the CQE into the held slot: the ring stays empty, so the wait has
    // to poll and cannot end on the ring check.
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
    // The held CQE still signalled the registered wake when it posted: drain
    // it, so the only readable event is the one this test arms below.
    assert!(
        wake.take().is_some(),
        "the held completion did not signal the registered wake"
    );
    client.leased_test_signal_wake_after_polls(1);
    client
        .wait_leased_flights(true)
        .expect("the signalled wake ends the wait");
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the wait was not counted exactly once"
    );
    assert!(
        counts.leased_worker_wait_timeouts == 0,
        "the signalled wake ended the wait, so it is not a timeout (polls {}, waits {}, spin {})",
        counts.leased_worker_wait_polls,
        counts.leased_worker_waits,
        counts.leased_worker_spin_hits
    );
    assert!(
        counts.leased_worker_wait_polls == 2,
        "the first slice timed out and the second reported the wake (polls {}, timeouts {}, spin {})",
        counts.leased_worker_wait_polls,
        counts.leased_worker_wait_timeouts,
        counts.leased_worker_spin_hits
    );
    assert_eq!(wake.take(), None, "the wait left its own signal undrained");
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, None)
        .expect("the released completion drains");
    assert_eq!(released.len(), 1, "the held write released no frame");
    client.clear_worker_wake();
}

/// One wait call covers at most the clamp window and spends at most 20 slices,
/// while the flight deadline that the caller repeats against stays in place.
#[test]
fn leased_wait_clamp_bounds_one_call_and_counts_its_slices() {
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
    // The held CQE still signalled the registered wake when it posted: drain
    // it, so the wait below has to spend its slices.
    assert!(
        wake.take().is_some(),
        "the held completion did not signal the registered wake"
    );
    let started = Instant::now();
    assert!(
        client.live_leased.worker_wake_registered
            && !client
                .live_config
                .as_ref()
                .is_some_and(|config| config.polled_writes),
        "premise: the wait parks in the slice loop on the worker wake"
    );
    client
        .wait_leased_flights(true)
        .expect("a wait without a completion is not an error");
    let elapsed = started.elapsed();
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the wait was not counted exactly once"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, 1,
        "no completion or wake arrived, which is the timeout class"
    );
    // The loop stops at the clamp window or at 20 slices, whichever comes
    // first, so one call never spends more than 20 slices. A descheduled
    // thread can find the 1 ms window already elapsed at loop entry; it then
    // spends zero slices, which is the same bound, not a missing wait.
    assert!(
        counts.leased_worker_wait_polls <= super::LEASED_WAIT_POLLS,
        "one clamp window spends at most {} 50 us slices, spent {}",
        super::LEASED_WAIT_POLLS,
        counts.leased_worker_wait_polls
    );
    assert!(
        counts.leased_worker_wait_polls > 0 || elapsed >= super::LEASED_WAIT_CLAMP,
        "a wait spent no slice before its clamp window elapsed (polls {}, elapsed {elapsed:?}, clamp {:?})",
        counts.leased_worker_wait_polls,
        super::LEASED_WAIT_CLAMP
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

/// A completion that posts while the loop polls ends the wait on the ring
/// check, even though the kernel's wake went to a descriptor the wait never
/// reads. This is the missed-wake workload F2 targets; the frame is synced
/// (synchronous tier), so its CQE cannot be ready before the first slice.
#[test]
fn leased_wait_ring_check_harvests_a_completion_posted_during_the_polls() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 32768);
    let registered = WakeFd::new();
    let inert = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(registered.registration());
    // The wait polls `worker_wake`. Point it at the inert descriptor while the
    // ring keeps the registered one: the kernel still signals the completion,
    // but the wait cannot be woken by it.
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
    let started = Instant::now();
    client
        .wait_leased_flights(true)
        .expect("a posted completion ends the wait");
    let waited = started.elapsed();
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_worker_waits, 1,
        "the wait was not counted exactly once"
    );
    assert_eq!(
        counts.leased_worker_wait_timeouts, 1,
        "the wait ended without a readable wake, which is the timeout class"
    );
    assert!(
        counts.leased_worker_wait_polls >= 1,
        "the synced frame must take longer than the first ring check: waited {waited:?}"
    );
    // The wait polled the inert descriptor, so the completion it harvested
    // could only come from the ring check; no readable event is left there.
    assert_eq!(
        inert.take(),
        None,
        "the wait returned with the inert descriptor still readable"
    );
    // A synchronous acknowledgement can need its covering flush too, so the
    // release may follow one more wait and progress.
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, None)
        .expect("the posted completion is delivered");
    let deadline = Instant::now() + Duration::from_secs(5);
    while released.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the harvested write released no frame"
        );
        client
            .wait_leased_flights(true)
            .expect("the covering flush's wait is not an error");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the covering flush is delivered");
    }
    assert_eq!(released.len(), 1, "the harvested write released no frame");
    client.clear_worker_wake();
}

/// A wait that starts past its flight deadline returns without a poll slice,
/// and one that starts before it never runs past it.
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
    assert!(
        wake.take().is_some(),
        "the held completion did not signal the registered wake"
    );
    // Pin the flight deadline: the second call must stop at it, not at a
    // fresh clamp window, and a call past it must spend no slice.
    client.live_leased.slots.at_mut(0).unwrap().deadline =
        Instant::now() + Duration::from_millis(2);
    client
        .wait_leased_flights(true)
        .expect("the first window is not an error");
    let first = fixture.metrics.snapshot().counts;
    assert!(
        (1..=20).contains(&first.leased_worker_wait_polls),
        "the first window spends between one and twenty slices, spent {}",
        first.leased_worker_wait_polls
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
