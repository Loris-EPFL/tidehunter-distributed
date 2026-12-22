//! S7: the synchronous tier with K>1 frames in flight.
//!
//! This module pins the acknowledgement side of the K-safe covering flush:
//!
//! * K frames complete into one namespace flush, and no receipt is released
//!   before that flush covers it (the slot-ring release gate);
//! * a flush captures only the completed prefix at submission time, so a frame
//!   completing later is never covered by the earlier flush.
//!
//! The fail-stop side of a failed flush is
//! `remote_db::leased_tests::sync_tier`.

use super::leased_tests::Fixture;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::tcp::{Client, LeasedSubmit};
use crate::distributed::write_timeline::WriteTimeline;
use std::time::{Duration, Instant};

/// One bounded wait for a fixture queue: a local-file operation retires well
/// inside it, so the cap only names a hang.
const TEST_DEADLINE: Duration = Duration::from_secs(5);

/// A writer whose synchronous frames share one namespace flush.
fn group_flush_writer(fixture: &Fixture, window: usize) -> Client {
    let mut client = fixture.writer_without_ahead();
    client.leased_test_group_flush();
    client.leased_test_flush_threshold(0);
    client.leased_test_set_window(window);
    client
}

/// Submit one single-batch frame with `queue_empty = false`, so the first
/// frame of the window is not forced onto per-frame FUA.
fn submit(client: &mut Client, fixture: &Fixture, sequence: u64, expected_id: u64) {
    let submitted = client
        .submit_leased_group(
            1,
            vec![fixture.batch(sequence)],
            &WriteTimeline::default(),
            2,
            false,
            false,
        )
        .expect("the frame is admitted");
    let LeasedSubmit::Submitted(id) = submitted else {
        panic!("frame {sequence} was deferred");
    };
    assert_eq!(
        id, expected_id,
        "frame ids must follow submission order: sequence={sequence}"
    );
}

/// Wait until every write CQE of the window has retired and been reaped into
/// the completion hold. Reaping is the observed progress; a hold keeps the
/// completion out of the slot ring.
fn wait_all_reaped(client: &mut Client, writes: u64) {
    let deadline = Instant::now() + TEST_DEADLINE;
    let mut released = Vec::new();
    while client.leased_test_reaped_writes() < writes {
        assert!(
            Instant::now() < deadline,
            "write CQEs did not retire: reaped={}, expected={writes}",
            client.leased_test_reaped_writes()
        );
        client
            .wait_leased_flights(false)
            .expect("the bound queue waits");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the bound queue harvests");
        assert!(
            released.is_empty(),
            "a held window released a receipt while its completions were held"
        );
    }
}

/// Drive the bound queue until `ready` observes the state the test needs. The
/// loop is bounded and every iteration is one real wait plus one harvest.
fn progress_until(
    client: &mut Client,
    released: &mut Vec<(u64, Vec<crate::distributed::tcp::DurableBatch>)>,
    ready: impl Fn(&Client) -> bool,
) {
    let deadline = Instant::now() + TEST_DEADLINE;
    while !ready(client) {
        assert!(
            Instant::now() < deadline,
            "the bound queue did not reach the expected state"
        );
        client
            .wait_leased_flights(false)
            .expect("the bound queue waits");
        client
            .progress_leased_flights(released, None)
            .expect("the bound queue harvests");
    }
}

#[test]
fn synchronous_k_frames_share_one_flush_and_are_acked_only_after_it() {
    for k in [2u64, 4] {
        let fixture = Fixture::new(DurabilityTier::Synchronous, 32768);
        let mut client = group_flush_writer(&fixture, k as usize);
        let timeline = WriteTimeline::default();
        let write_ids: Vec<u64> = (1..=k).collect();
        client.leased_test_hold_completions(&write_ids);
        for sequence in 0..k {
            submit(&mut client, &fixture, sequence, sequence + 1);
        }
        wait_all_reaped(&mut client, k);
        assert_eq!(
            client.leased_test_flush_state(),
            (0, None),
            "k={k}: no flush may exist before a frame completes"
        );
        // Deliver the whole window in one pass: the flush captures its
        // contiguous completed prefix, which is all K frames.
        client.leased_test_release_held();
        let mut released = Vec::new();
        client
            .progress_leased_flights(&mut released, Some(&timeline))
            .expect("the completed window harvests");
        assert!(
            released.is_empty(),
            "k={k}: a receipt was released before the covering flush"
        );
        let (flushed, flush_id) = client.leased_test_flush_state();
        assert_eq!(flushed, 0, "k={k}: no frame is flushed yet");
        let flush_id = flush_id.expect("k={k}: the window must submit one covering flush");
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.leased_flushes, 1, "k={k}: one flush per window");
        assert_eq!(
            counts.leased_flush_covered_frames, k,
            "k={k}: the flush must cover every frame of the window"
        );
        assert_eq!(
            counts.leased_flush_bytes,
            k * 4096,
            "k={k}: one block per single-batch frame"
        );
        assert_eq!(
            counts.max_leased_flush_covered_frames, k,
            "k={k}: frames-per-flush peak"
        );
        // The flush CQE is the only remaining proof: hold it and show that the
        // acknowledgement still does not move.
        client.leased_test_hold_completions(&[flush_id]);
        client
            .progress_leased_flights(&mut released, Some(&timeline))
            .expect("the held flush CQE harvests nothing");
        assert!(
            released.is_empty(),
            "k={k}: a receipt was released while the flush CQE was held"
        );
        assert_eq!(client.leased_test_flush_state().0, 0, "k={k}");
        client.leased_test_release_held();
        client
            .drain_leased_flights(&mut released, Some(&timeline))
            .expect("the covering flush releases the window");
        assert_eq!(
            released.iter().map(|entry| entry.0).collect::<Vec<_>>(),
            write_ids,
            "k={k}: release order is frame order"
        );
        assert!(
            client.leased_test_flush_state().0 >= k,
            "k={k}: every released frame is covered by the flush"
        );
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.leased_flush_samples, 1, "k={k}");
        assert!(
            counts.leased_flush_ns > 0,
            "k={k}: the flush wait was not observed"
        );
        drop(client);
        assert_eq!(
            fixture.metrics.snapshot().counts.leased_frames,
            k,
            "k={k}: every frame of the window is acknowledged"
        );
    }
}

#[test]
fn synchronous_flush_capture_excludes_a_frame_that_completes_later() {
    const K: u64 = 2;
    let fixture = Fixture::new(DurabilityTier::Synchronous, 32768);
    let mut client = group_flush_writer(&fixture, (K + 1) as usize);
    let timeline = WriteTimeline::default();
    // K frames complete; the K+1-th stays reaped and held, so the flush capture
    // sees only the first K.
    client.leased_test_hold_completions(&(1..=K + 1).collect::<Vec<_>>());
    for sequence in 0..=K {
        submit(&mut client, &fixture, sequence, sequence + 1);
    }
    wait_all_reaped(&mut client, K + 1);
    // Keep the late frame's completion held; the next pass delivers only the
    // first K completions into the flush capture.
    client.leased_test_hold_completions(&[K + 1]);
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released, Some(&timeline))
        .expect("the completed prefix harvests");
    assert!(
        released.is_empty(),
        "the first flush must not release a receipt before it completes"
    );
    let flush_id = client
        .leased_test_flush_state()
        .1
        .expect("the completed prefix must submit a covering flush");
    // Hold that flush. The late frame's completion is no longer in the hold
    // set, so this pass completes it, but the flush CQE stays held: coverage
    // cannot advance, and nothing is released.
    client.leased_test_hold_completions(&[flush_id]);
    client
        .progress_leased_flights(&mut released, Some(&timeline))
        .expect("the held flush CQE harvests nothing");
    assert!(released.is_empty(), "the held flush released a receipt");
    assert_eq!(
        client.leased_test_flush_state().0,
        0,
        "a held flush cannot cover a frame"
    );
    client.leased_test_release_held();
    progress_until(&mut client, &mut released, |client| {
        client.leased_test_flush_state().0 >= K
    });
    assert_eq!(
        released.iter().map(|entry| entry.0).collect::<Vec<_>>(),
        (1..=K).collect::<Vec<_>>(),
        "the flush must cover exactly the frames captured at submission"
    );
    assert_eq!(
        client.leased_test_flush_state().0,
        K,
        "the late frame stays above the flush's coverage"
    );
    // The late frame needs its own flush, which covers only it.
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .expect("the late frame is flushed on its own");
    assert_eq!(
        released.iter().map(|entry| entry.0).collect::<Vec<_>>(),
        (1..=K + 1).collect::<Vec<_>>(),
        "the late frame releases only after the flush that covers it"
    );
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(counts.leased_flushes, 2, "one flush per capture");
    assert_eq!(
        counts.leased_flush_covered_frames,
        K + 1,
        "the two captures cover K frames and then the late frame"
    );
    assert_eq!(
        counts.max_leased_flush_covered_frames, K,
        "the widest capture stays K frames"
    );
    drop(client);
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_frames,
        K + 1,
        "every frame is acknowledged once its own flush covered it"
    );
}
