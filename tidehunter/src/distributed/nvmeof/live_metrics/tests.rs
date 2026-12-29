use super::*;

impl LiveNvmeCounters {
    /// Copy of every counter of this producer, for test deltas; the snapshot is
    /// not a barrier.
    pub(crate) fn counts(&self) -> LiveNvmeCounts {
        self.snapshot()
    }

    /// The poll slices one parked wait spent. Each slice is one `ppoll` call.
    pub(crate) fn record_leased_worker_wait_polls(&self, polls: u64) {
        // Relaxed: independent wait evidence, not queue-state publication.
        self.leased_worker_wait_polls
            .fetch_add(polls, Ordering::Relaxed);
    }
}

/// Bucket of every boundary of the three frame-shape histograms.
#[test]
fn frame_shape_buckets_map_each_boundary() {
    for (members, bucket) in [
        (1, 0),
        (2, 1),
        (3, 2),
        (4, 2),
        (5, 3),
        (8, 3),
        (9, 4),
        (16, 4),
        (17, 5),
        (32, 5),
        (33, 6),
        (64, 6),
        (65, 7),
        (128, 7),
        (129, 8),
        (256, 8),
        (257, 9),
        (512, 9),
        (513, 10),
        (4096, 10),
    ] {
        assert_eq!(
            LiveNvmeCounters::frame_member_bucket(members),
            bucket,
            "member count {members} belongs to bucket {bucket}"
        );
    }
    for (batches, bucket) in [
        (1, 0),
        (2, 1),
        (3, 2),
        (4, 2),
        (5, 3),
        (8, 3),
        (9, 4),
        (16, 4),
        (17, 5),
        (256, 5),
    ] {
        assert_eq!(
            LiveNvmeCounters::frame_batch_bucket(batches),
            bucket,
            "batch count {batches} belongs to bucket {bucket}"
        );
    }
    for (fill, bucket) in [
        (0, 0),
        (1, 1),
        (512, 1),
        (513, 2),
        (1024, 2),
        (1025, 3),
        (1536, 3),
        (1537, 4),
        (3584, 7),
        (3585, 8),
        (4095, 8),
    ] {
        assert_eq!(
            LiveNvmeCounters::frame_last_block_bucket(fill),
            bucket,
            "last-block fill {fill} belongs to bucket {bucket}"
        );
    }
}

/// One frame of known shape moves every frame counter and exactly one bucket
/// of each histogram; without a block tail (the packed layout) the last-block
/// histogram stays empty.
#[test]
fn a_recorded_frame_moves_every_counter_and_bucket() {
    let record = |last_block_fill| {
        let metrics = LiveNvmeMetrics::new();
        let producer = metrics.register().unwrap();
        producer.record_leased_frame(4096, 3);
        producer.record_leased_frame_evidence(1000, 800, 5, 3, last_block_fill);
        metrics.snapshot().counts
    };
    let block = record(Some(1000));
    assert_eq!(block.leased_frames, 1, "one frame is recorded");
    assert_eq!(
        block.leased_bytes, 4096,
        "the file bytes are the block length"
    );
    assert_eq!(block.leased_frame_batches, 3, "three batches are recorded");
    assert_eq!(
        block.leased_frame_encoded_bytes, 1000,
        "the exact encoded length is recorded before rounding"
    );
    assert_eq!(
        block.leased_payload_bytes, 800,
        "the member payload bytes are recorded"
    );
    let mut members = [0u64; FRAME_MEMBER_BUCKETS];
    members[3] = 1;
    assert_eq!(
        block.leased_frame_member_buckets, members,
        "5 members is the 5-8 bucket alone"
    );
    let mut batches = [0u64; FRAME_BATCH_BUCKETS];
    batches[2] = 1;
    assert_eq!(
        block.leased_frame_batch_buckets, batches,
        "3 batches is the 3-4 bucket alone"
    );
    let mut fill = [0u64; FRAME_LAST_BLOCK_BUCKETS];
    fill[2] = 1;
    assert_eq!(
        block.leased_frame_last_block_buckets, fill,
        "a 1000-byte frame fills the 513-1024 bucket of its last block"
    );
    let packed = record(None);
    assert_eq!(
        packed.leased_frame_member_buckets, members,
        "a packed frame records the same member bucket"
    );
    assert_eq!(
        packed.leased_frame_batch_buckets, batches,
        "a packed frame records the same batch bucket"
    );
    assert!(
        packed
            .leased_frame_last_block_buckets
            .iter()
            .all(|n| *n == 0),
        "a packed frame keeps no block tail: {:?}",
        packed.leased_frame_last_block_buckets
    );
}

#[test]
fn leased_worker_waits_sum_across_producers() {
    let metrics = LiveNvmeMetrics::new();
    let first = metrics.register().unwrap();
    let second = metrics.register().unwrap();
    first.record_leased_worker_wait(false);
    first.record_leased_worker_wait(true);
    second.record_leased_worker_wait(true);
    first.record_leased_worker_wait_polls(4);
    second.record_leased_worker_wait_polls(3);
    let counts = metrics.snapshot().counts;
    assert_eq!(counts.leased_worker_waits, 3);
    assert_eq!(counts.leased_worker_wait_timeouts, 2);
    assert_eq!(
        counts.leased_worker_wait_polls, 7,
        "poll slices sum across producers"
    );
}

/// The controller connect timer sums blocking connects across producers.
#[test]
fn controller_connect_ns_sums_producer_timings() {
    let metrics = LiveNvmeMetrics::new();
    let first = metrics.register().unwrap();
    let second = metrics.register().unwrap();
    first.record_timing(LiveTimingStage::ControllerConnect, 1_500, 1);
    second.record_timing(LiveTimingStage::ControllerConnect, 2_500, 1);
    assert_eq!(
        metrics.controller_connect_ns(),
        4_000,
        "both producers' controller connect time is summed"
    );
}
