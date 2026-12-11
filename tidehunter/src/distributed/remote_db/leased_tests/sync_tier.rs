//! S7: a failed covering flush at the synchronous tier with K>1 frames in
//! flight.
//!
//! The covering flush is the acknowledgement proof of every non-FUA frame of
//! the window. When it fails, the tier has no proof for any of them: the
//! worker fail-stops, nothing is released, and every unresolved member learns
//! `unknown`.

use super::*;

/// One bounded wait for the worker's fixture queue: a local-file operation
/// retires well inside it, so the cap only names a hang.
const TEST_DEADLINE: Duration = Duration::from_secs(5);

#[test]
fn synchronous_flush_failure_fail_stops_and_reports_every_member_unknown() {
    for k in [2u64, 4] {
        let fixture = Fixture::new(DurabilityTier::Synchronous, 32768);
        let mut client = fixture.writer();
        client.leased_test_group_flush();
        client.leased_test_flush_threshold(0);
        client.leased_test_force_group_flush();
        client.leased_test_set_window(k as usize);
        client.leased_test_single_batch_groups();
        // Hold the whole window's write CQEs, so all K frames are in flight
        // when the single covering flush is submitted.
        client.leased_test_hold_completions(&(1..=k).collect::<Vec<_>>());
        client.leased_test_fail_flush(-libc::EIO);
        let (worker, failure) = worker(&fixture, client);
        let guard = worker.client.lock();
        let replies: Vec<_> = (0..k)
            .map(|sequence| {
                worker
                    .enqueue(1, vec![fixture.batch(sequence)])
                    .expect("the owner admits the append")
            })
            .collect();
        drop(guard);
        let deadline = Instant::now() + TEST_DEADLINE;
        while fixture.metrics.snapshot().counts.max_leased_in_flight < k {
            assert!(
                Instant::now() < deadline,
                "k={k}: the window never reached {k} frames in flight"
            );
            thread::yield_now();
        }
        // Every write CQE must be reaped into the hold before the hold is
        // released; otherwise the window completes one frame per harvest and
        // the flush captures a shorter prefix.
        while worker.client.lock().leased_test_reaped_writes() < k {
            assert!(
                Instant::now() < deadline,
                "k={k}: write CQEs did not retire into the hold"
            );
            thread::yield_now();
        }
        for (sequence, reply) in replies.iter().enumerate() {
            assert!(
                matches!(reply.try_recv(), Err(mpsc::TryRecvError::Empty)),
                "k={k}: member {sequence} resolved before the covering flush"
            );
        }
        assert_eq!(
            fixture.metrics.snapshot().counts.leased_frames,
            0,
            "k={k}: a frame was released before the covering flush"
        );
        worker.client.lock().leased_test_release_held();
        for (sequence, reply) in replies.into_iter().enumerate() {
            let error = reply
                .recv_timeout(TEST_DEADLINE)
                .expect("the fail-stop resolves every member")
                .expect_err("a failed covering flush must not acknowledge");
            assert_eq!(
                error.uncertain_version,
                Some(fixture.batch(sequence as u64).version()),
                "k={k}: member {sequence} must be the unknown version"
            );
            assert!(
                error.to_string().contains("unknown"),
                "k={k}: member {sequence} is not reported unknown: {error}"
            );
        }
        assert!(
            failure.load(Ordering::Acquire),
            "k={k}: a failed covering flush must fail-stop the owner"
        );
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(
            counts.leased_frames, 0,
            "k={k}: a failed covering flush acknowledged a frame"
        );
        assert_eq!(counts.leased_flushes, 1, "k={k}: one covering flush");
        assert_eq!(
            counts.leased_flush_covered_frames, k,
            "k={k}: the failed flush covered the whole window"
        );
        assert_eq!(
            counts.max_leased_flush_covered_frames, k,
            "k={k}: frames-per-flush peak"
        );
        assert_eq!(
            counts.leased_flush_samples, 0,
            "k={k}: a failed flush has no successful observation"
        );
        assert_eq!(counts.fua_writes, 0, "k={k}: no frame took per-frame FUA");
        assert_eq!(
            counts.unknown_writes, 1,
            "k={k}: one failed flush is one unknown outcome"
        );
        drop(worker);
    }
}
