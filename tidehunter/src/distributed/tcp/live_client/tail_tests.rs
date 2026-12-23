use super::super::Client;
use super::HeldWrite;
use super::leased_tests::{Fixture, submitted_id};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::write_timeline::WriteTimeline;
use std::thread;
use std::time::Instant;

fn progress_until(
    client: &mut Client,
    released: &mut Vec<(u64, crate::distributed::tcp::Receipts)>,
    timeline: &WriteTimeline,
    ready: impl Fn(&Client) -> bool,
) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while !ready(client) {
        assert!(
            Instant::now() < deadline,
            "leased tail test progress deadline expired"
        );
        client.wait_leased_flights().unwrap();
        client
            .progress_leased_flights(released, Some(timeline))
            .unwrap();
    }
}

/// Seals one page-sized frame, which its own page write completes, and returns
/// the flight id.
fn submit_one(
    client: &mut Client,
    fixture: &Fixture,
    timeline: &WriteTimeline,
    sequence: u64,
) -> u64 {
    submitted_id(
        client
            .submit_leased_group(
                1,
                vec![fixture.page_batch(sequence, 1)],
                timeline,
                2,
                true,
                false,
            )
            .unwrap(),
    )
}

#[test]
fn leased_tail_skips_pre_arm_frames_and_collects_completed_ring_slots() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    let timeline = WriteTimeline::default();
    timeline.arm(1, 1).unwrap();
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    submit_one(&mut client, &fixture, &timeline, 0);
    client.leased_tail_arm(1);
    client.leased_test_release_held();
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .unwrap();
    let pre_arm = client.leased_tail_collect();
    assert_eq!(pre_arm.count, 0, "a pre-arm frame has no completion time");
    assert_eq!(pre_arm.pre_arm_frames_skipped, 1);
    assert_eq!(pre_arm.sum_ns, 0);

    client.leased_tail_arm(1);
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    submit_one(&mut client, &fixture, &timeline, 1);
    let overtaking = submit_one(&mut client, &fixture, &timeline, 2);
    progress_until(&mut client, &mut released, &timeline, |client| {
        client
            .live_leased
            .slots
            .iter()
            .any(|slot| slot.id == overtaking && slot.released)
    });
    let observed = Instant::now();
    while Instant::now() == observed {
        thread::yield_now();
    }
    let collected = client.leased_tail_collect();
    assert_eq!(
        collected.count, 1,
        "only the completed framed slot is recorded"
    );
    assert_eq!(collected.overtaken, 1, "frame 3 overtook held frame 2");
    assert_eq!(collected.collected_before_front_pass, 1);
    assert_eq!(collected.pre_arm_frames_skipped, 0);
    assert!(collected.max_ns > 0, "age so far is positive");
}

#[test]
fn leased_tail_records_each_popped_frame_and_skips_a_tail_marker() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    let timeline = WriteTimeline::default();
    timeline.arm(1, 1).unwrap();
    client.leased_tail_arm(1);
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    submit_one(&mut client, &fixture, &timeline, 0);
    let overtaking = submit_one(&mut client, &fixture, &timeline, 1);
    let mut released = Vec::new();
    progress_until(&mut client, &mut released, &timeline, |client| {
        client
            .live_leased
            .slots
            .iter()
            .any(|slot| slot.id == overtaking && slot.released)
    });
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .unwrap();
    let histogram = client.leased_tail_collect();
    assert_eq!(histogram.count, 2, "both frames pop in the contiguous pass");
    assert_eq!(histogram.overtaken, 1, "frame 2 overtook held frame 1");
    assert_eq!(histogram.collected_before_front_pass, 0);
    assert_eq!(histogram.pre_arm_frames_skipped, 0);
    assert_eq!(histogram.buckets.iter().sum::<u64>(), 2);

    client.leased_tail_arm(1);
    client.write_leased_skip().unwrap();
    let mut drained = Vec::new();
    client
        .drain_leased_flights(&mut drained, Some(&timeline))
        .unwrap();
    let after_skip = client.leased_tail_collect();
    assert_eq!(after_skip.count, 0, "a skip marker is not a frame sample");
    assert_eq!(after_skip.pre_arm_frames_skipped, 0);
}

#[test]
fn leased_tail_side_tables_are_per_client_for_colliding_frame_ids() {
    let first_fixture = Fixture::new_with_partitions(32768, vec![2]);
    let second_fixture = Fixture::new_with_partitions(32768, vec![3]);
    let mut first = first_fixture.writer();
    let mut second = second_fixture.writer();
    let timeline = WriteTimeline::default();
    timeline.arm(1, 1).unwrap();
    first.leased_tail_arm(1);
    let _hold = first.leased_test_hold(HeldWrite::Frame(0));
    submit_one(&mut first, &first_fixture, &timeline, 0);
    let overtaking = submit_one(&mut first, &first_fixture, &timeline, 1);
    let mut first_released = Vec::new();
    progress_until(&mut first, &mut first_released, &timeline, |client| {
        client
            .live_leased
            .slots
            .iter()
            .any(|slot| slot.id == overtaking && slot.released)
    });
    second.leased_tail_arm(1);
    submit_one(&mut second, &second_fixture, &timeline, 0);
    let mut second_released = Vec::new();
    second
        .drain_leased_flights(&mut second_released, Some(&timeline))
        .unwrap();
    let second_histogram = second.leased_tail_collect();
    let first_histogram = first.leased_tail_collect();
    assert_eq!(second_histogram.count, 1, "owner 3 records its frame");
    assert_eq!(second_histogram.overtaken, 0);
    assert_eq!(
        second_histogram.collected_before_front_pass, 0,
        "owner 3 pops its own front"
    );
    assert_eq!(first_histogram.count, 1, "owner 2 records frame 2");
    assert_eq!(
        first_histogram.overtaken, 1,
        "frame 2 overtook held frame 1"
    );
    assert_eq!(first_histogram.collected_before_front_pass, 1);
    first.leased_test_release_held();
    first
        .drain_leased_flights(&mut first_released, Some(&timeline))
        .unwrap();
}
