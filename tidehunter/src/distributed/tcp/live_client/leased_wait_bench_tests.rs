//! In-process measurement of the acknowledgement wait when the completion is
//! not readable through the wake descriptor.
//!
//! Three arms: the old single clamp poll and the new ring-checking poll loop on
//! a completion that is already in the ring with its wake drained (the spin is
//! skipped, since it is the one step that would harvest it), and the new wait
//! on a healthy wake, which must not pay a short-poll loop. The
//! delayed-completion-with-missed-wake workload is exercised by
//! `leased_wait_ring_check_harvests_a_completion_posted_during_the_polls` in
//! `leased_wait_tests`: one synchronous frame whose kernel signal goes to a
//! descriptor the wait never polls. Repeated synced frames cannot be staged in
//! one released fixture without tripping its owner-side frame bookkeeping.
//!
//! Limits: one host. This is not an injected 1-2 ms device delay, proves no
//! production p99 gain and carries no cache claim. The field counter for the
//! missed-wake state is `leased_worker_wait_timeouts_total`.

use super::leased_tests::Fixture;
use super::leased_wait_tests::WakeFd;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::tcp::LeasedSubmit;
use crate::distributed::write_timeline::WriteTimeline;
use std::time::{Duration, Instant};

/// One clamp-poll arm spends a full millisecond, so the sample count is kept
/// modest: 200 samples cost 0.2 s of polling in total.
const SAMPLES: usize = 200;

fn nearest_rank(sorted: &[Duration], numerator: usize, denominator: usize) -> Duration {
    let rank = sorted.len() * numerator / denominator;
    sorted[rank.min(sorted.len() - 1)]
}

fn report(arm: &str, samples: &mut [Duration]) -> (Duration, Duration) {
    samples.sort_unstable();
    let p50 = nearest_rank(samples, 50, 100);
    let p99 = nearest_rank(samples, 99, 100);
    println!(
        "{arm}: n={} p50={:?} p99={:?} max={:?}",
        samples.len(),
        p50,
        p99,
        samples[samples.len() - 1]
    );
    (p50, p99)
}

/// The old wait's last step on this state: one `poll` of the 1 ms clamp on the
/// drained wake. The spin is excluded because it is the step the state already
/// assumes failed.
fn old_clamp_poll(fd: std::os::fd::RawFd) -> Duration {
    let mut descriptor = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let started = Instant::now();
    // SAFETY: descriptor points to one valid pollfd; poll does not retain it.
    let result = unsafe { libc::poll(&mut descriptor, 1, 1) };
    let waited = started.elapsed();
    assert_eq!(result, 0, "the drained wake reported a readable event");
    waited
}

#[test]
#[ignore = "explicit in-process acknowledgement-wait measurement; run with --release --nocapture"]
fn leased_wait_no_wake_reaction() {
    assert!(
        !cfg!(debug_assertions),
        "run this ignored measurement with --release"
    );
    // One 4 MiB extent holds every 4 KiB frame of both arms: an extent
    // rollover would add its control round to the sample spacing, not to the
    // wait.
    let fixture = Fixture::new(DurabilityTier::Native, 4 * 1024 * 1024);
    let wake = WakeFd::new();
    let mut client = fixture.writer();
    client.leased_test_hold_completions(&[]);
    client.set_worker_wake(wake.registration());
    client.leased_test_skip_wait_spin(true);
    let timeline = WriteTimeline::default();
    let mut old = Vec::with_capacity(SAMPLES);
    let mut new = Vec::with_capacity(SAMPLES);
    let mut released = Vec::new();
    for sequence in 0..SAMPLES {
        assert!(
            matches!(
                client
                    .submit_leased_group(
                        1,
                        vec![fixture.batch(sequence as u64)],
                        &timeline,
                        2,
                        true,
                        false
                    )
                    .expect("the fixture submits one frame"),
                LeasedSubmit::Submitted(_)
            ),
            "frame {sequence} was deferred on an idle window"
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
                "frame {sequence} posted no write CQE"
            );
            std::hint::spin_loop();
        }
        assert!(
            wake.take().is_some(),
            "frame {sequence} did not signal the registered wake"
        );
        old.push(old_clamp_poll(wake.registration()));
        let started = Instant::now();
        client
            .wait_leased_flights(true)
            .expect("a posted completion ends the wait");
        new.push(started.elapsed());
        released.clear();
        client
            .progress_leased_flights(&mut released, None)
            .expect("the posted completion is delivered");
        assert_eq!(
            released.len(),
            1,
            "frame {sequence} released {} frames",
            released.len()
        );
    }
    let (old_p50, _) = report("old clamp poll (spin excluded)", &mut old);
    let (_, new_p99) = report("ring-checking poll loop", &mut new);
    assert!(
        old_p50 > new_p99,
        "the mechanism did not shorten the no-wake wait: old p50 {old_p50:?} vs new p99 {new_p99:?}"
    );
    // A healthy wake must not pay a short-poll loop: the frame's completion
    // arrives in microseconds and either the spin or the first slice claims it.
    let polls_before = fixture.metrics.snapshot().counts.leased_worker_wait_polls;
    let waits_before = fixture.metrics.snapshot().counts.leased_worker_waits;
    let mut natural = Vec::with_capacity(SAMPLES);
    for sequence in 0..SAMPLES {
        assert!(
            matches!(
                client
                    .submit_leased_group(
                        1,
                        vec![fixture.batch(sequence as u64)],
                        &timeline,
                        2,
                        true,
                        false
                    )
                    .expect("the fixture submits one frame"),
                LeasedSubmit::Submitted(_)
            ),
            "frame {sequence} was deferred on an idle window"
        );
        let started = Instant::now();
        client
            .wait_leased_flights(true)
            .expect("a live frame's wait is not an error");
        natural.push(started.elapsed());
        released.clear();
        client
            .progress_leased_flights(&mut released, None)
            .expect("the live completion is delivered");
        // A wake can belong to an earlier frame's completion, which progress
        // already harvested; keep waiting for this frame's reply within a bound.
        let deadline = Instant::now() + Duration::from_secs(5);
        while released.is_empty() {
            assert!(
                Instant::now() < deadline,
                "frame {sequence} released no reply"
            );
            client
                .wait_leased_flights(true)
                .expect("a live frame's wait is not an error");
            client
                .progress_leased_flights(&mut released, None)
                .expect("the live completion is delivered");
        }
        assert_eq!(
            released.len(),
            1,
            "frame {sequence} released {} frames",
            released.len()
        );
    }
    let counts = fixture.metrics.snapshot().counts;
    let polls = counts.leased_worker_wait_polls - polls_before;
    let waits = counts.leased_worker_waits - waits_before;
    report("healthy wake", &mut natural);
    println!("healthy wake: waits={waits} polls={polls} for {SAMPLES} frames");
    assert!(
        polls <= 2 * SAMPLES as u64,
        "a healthy wake spent {polls} poll slices for {SAMPLES} frames; a short-poll loop would spend up to {SAMPLES} * 20"
    );
    client.clear_worker_wake();
}
