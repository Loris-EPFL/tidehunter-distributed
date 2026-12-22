//! S4 gate: the copy lanes are covered by the design's tests 3, 8 and 11.
//!
//! - byte identity (11): a lane-encoded frame equals `LiveFrame::encode_into`
//!   for every member shape, with an absent, full, or running pool;
//! - overload (8): a full or absent lane copies inline, is counted, and no
//!   queue or block pool grows across frames;
//! - unsealed stage (3, component half): an assembly that is never sealed owns
//!   no frame buffer and leaves the next frame's bytes untouched.
//!
//! The client-level half of test 3 (an unsealed frame reserves no WAL position
//! and writes no byte) lives next to the leased fixtures, in `leased_tests`.

use super::*;
use crate::distributed::codec::{BatchLimits, CompleteBatch, Mutation};
use crate::distributed::group::{GroupLimits, LiveFrame};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::types::{BatchId, BatchVersion};
use crate::key_shape::{KeyShape, KeyType};
use minibytes::Bytes;
use std::time::{Duration, Instant};

fn shape() -> KeyShape {
    KeyShape::new_single(32, 1, KeyType::uniform(1))
}

fn limits() -> (BatchLimits, GroupLimits) {
    (
        BatchLimits {
            max_operations: 16,
            max_encoded_bytes: 128 * 1024,
        },
        GroupLimits {
            max_batches: LANE_MEMBERS_MAX as u32,
            max_encoded_bytes: LANE_FRAME_MAX,
        },
    )
}

fn batches(sizes: &[usize]) -> Vec<CompleteBatch> {
    let shape = shape();
    let (batch_limits, _) = limits();
    let keyspace = shape.iter_ks().next().unwrap().id();
    sizes
        .iter()
        .enumerate()
        .map(|(index, &size)| {
            CompleteBatch::new(
                &shape,
                BatchId {
                    database: [1; 16],
                    operation: [index as u8; 16],
                },
                BatchVersion {
                    epoch: 2,
                    sequence: index as u64,
                },
                vec![Mutation::Put {
                    keyspace,
                    key: Bytes::from(vec![index as u8; 32]),
                    value: Bytes::from(vec![index as u8; size]),
                }],
                batch_limits,
            )
            .unwrap()
        })
        .collect()
}

fn frame(sizes: &[usize]) -> LiveFrame {
    let shape = shape();
    let (batch_limits, group_limits) = limits();
    LiveFrame::new(&shape, batches(sizes), batch_limits, group_limits).unwrap()
}

fn exact_frame(sizes: &[usize]) -> LiveFrame {
    let shape = shape();
    let (batch_limits, group_limits) = limits();
    LiveFrame::new_exact(&shape, batches(sizes), batch_limits, group_limits).unwrap()
}

fn deadline() -> Instant {
    Instant::now() + PROGRESS_CAP
}

fn pool(lanes: usize) -> LeasedLanes {
    let mut pool = LeasedLanes::default();
    if lanes != 0 {
        pool.start_with(1, lanes);
    }
    pool
}

fn reference(group: &LiveFrame) -> Vec<u8> {
    let mut frame = vec![0xa5; group.len()];
    group.encode_into(&mut frame).unwrap();
    frame
}

#[test]
fn lane_encoded_frames_are_byte_identical_to_the_inline_encoder() {
    let shapes: &[&[usize]] = &[
        &[0],
        &[1],
        &[7],
        &[8],
        &[1024],
        &[4088],
        &[4089],
        &[64, 64],
        &[1, 7, 8, 1024],
        &[4089, 0, 3],
        &[1024; 8],
        // At or above the byte threshold: these are the shapes a lane serves.
        &[8192, 8192],
        &[4096, 4096, 4000],
    ];
    for sizes in shapes {
        let group = frame(sizes);
        let expected = reference(&group);
        for lanes in [0, 1, 2, 4] {
            let mut pool = pool(lanes);
            let mut assembly = pool.dispatch(&group);
            let staged =
                lanes != 0 && sizes.len() >= LANE_MIN_MEMBERS && group.len() >= LANE_MIN_BYTES;
            assert_eq!(
                assembly.is_lane(),
                staged,
                "pool of {lanes} lanes reported lane={} for sizes {sizes:?}",
                assembly.is_lane()
            );
            assert_eq!(
                assembly.lane_jobs() + assembly.inline_jobs(),
                sizes.len() as u64,
                "every member must be copied exactly once for sizes {sizes:?}"
            );
            // First seal as the frame path finds it: the lanes may or may not
            // have finished, so this covers the opportunistic fallback too.
            let mut encoded = vec![0xa5; group.len()];
            pool.seal(&group, &mut assembly, &mut encoded).unwrap();
            assert_eq!(
                encoded, expected,
                "lane frame differs from encode_into: sizes={sizes:?} lanes={lanes}"
            );
            // Then pin the lane-placement path: wait for every block and seal
            // the same assembly again into a fresh destination.
            if staged {
                pool.collect(&mut assembly, deadline()).unwrap();
                let mut placed = vec![0xa5; group.len()];
                pool.seal(&group, &mut assembly, &mut placed).unwrap();
                assert!(
                    assembly.used_blocks(),
                    "the seal fell back inline instead of placing lane blocks: sizes={sizes:?}"
                );
                assert_eq!(
                    placed, expected,
                    "block placement differs from encode_into: sizes={sizes:?} lanes={lanes}"
                );
            }
            pool.release(&mut assembly);
        }
    }
}

#[test]
fn lane_staging_follows_the_frame_byte_threshold() {
    let mut lanes = pool(2);
    // Two 64 B members: the ~400 B encoded payload shape that used to be
    // staged by the member count alone.
    let small = frame(&[64, 64]);
    assert_eq!(
        small.batches().len(),
        2,
        "the small frame must have two members"
    );
    assert!(
        small.len() < LANE_MIN_BYTES,
        "the small frame is {} B, not below the {} B threshold",
        small.len(),
        LANE_MIN_BYTES
    );
    let payload: usize = small
        .batches()
        .iter()
        .map(|batch| batch.encoded().len())
        .sum();
    assert!(
        payload < 512,
        "the small frame carries {payload} B of member payload (two 64 B values plus headers)"
    );
    let mut assembly = lanes.dispatch(&small);
    assert!(
        !assembly.is_lane(),
        "a {} B two-member frame took a copy lane",
        small.len()
    );
    assert_eq!(
        assembly.inline_jobs(),
        2,
        "the inline path copied {} of 2 members",
        assembly.inline_jobs()
    );
    lanes.release(&mut assembly);

    let large = frame(&[8192, 8192]);
    assert!(
        large.len() >= LANE_MIN_BYTES,
        "the large frame is {} B, below the {} B threshold",
        large.len(),
        LANE_MIN_BYTES
    );
    let mut assembly = lanes.dispatch(&large);
    assert!(
        assembly.is_lane(),
        "a {} B frame did not take a copy lane",
        large.len()
    );
    assert_eq!(
        assembly.lane_jobs(),
        2,
        "the lanes took {} of 2 members",
        assembly.lane_jobs()
    );
    lanes.collect(&mut assembly, deadline()).unwrap();
    lanes.release(&mut assembly);
}

#[test]
fn lane_sealed_exact_frames_match_the_inline_encoder() {
    // Packed mode hands exact-length frames to the same sealer the block
    // layout uses. The frame header differs (version 2, no block tail), so the
    // lane placement paths must reproduce `encode_into` for exact frames too.
    let shapes: &[&[usize]] = &[
        &[1],
        &[7],
        &[1024],
        &[1, 7, 8, 1024],
        &[4089, 0, 3],
        &[1024; 8],
        &[8192, 8192],
    ];
    for sizes in shapes {
        let group = exact_frame(sizes);
        let expected = reference(&group);
        for lanes in [0, 1, 2] {
            let mut pool = pool(lanes);
            let mut assembly = pool.dispatch(&group);
            let mut encoded = vec![0xa5; group.len()];
            pool.seal(&group, &mut assembly, &mut encoded).unwrap();
            assert_eq!(
                encoded, expected,
                "exact lane frame differs from encode_into: sizes={sizes:?} lanes={lanes}"
            );
            let staged =
                lanes != 0 && sizes.len() >= LANE_MIN_MEMBERS && group.len() >= LANE_MIN_BYTES;
            if staged {
                pool.collect(&mut assembly, deadline()).unwrap();
                let mut placed = vec![0xa5; group.len()];
                pool.seal(&group, &mut assembly, &mut placed).unwrap();
                assert!(
                    assembly.used_blocks(),
                    "the exact seal fell back inline instead of placing lane blocks: sizes={sizes:?}"
                );
                assert_eq!(
                    placed, expected,
                    "exact block placement differs from encode_into: sizes={sizes:?}"
                );
            }
            pool.release(&mut assembly);
        }
    }
}

#[test]
fn a_resumed_submission_seals_the_same_blocks_twice() {
    let group = frame(&[8192, 8192]);
    let expected = reference(&group);
    let mut pool = pool(2);
    let mut assembly = pool.dispatch(&group);
    pool.collect(&mut assembly, deadline()).unwrap();
    let mut first = vec![0u8; group.len()];
    let mut second = vec![0u8; group.len()];
    pool.seal(&group, &mut assembly, &mut first).unwrap();
    assert!(
        assembly.used_blocks(),
        "the first seal took the inline path"
    );
    // A write-resume retry acquires a fresh queue buffer and seals again into
    // it. The member blocks must still be there; consuming them on the first
    // seal would write a CRC-valid frame with zeroed members.
    pool.seal(&group, &mut assembly, &mut second).unwrap();
    assert!(
        assembly.used_blocks(),
        "the retry seal took the inline path instead of the retained blocks"
    );
    assert_eq!(first, expected, "the first seal differs from encode_into");
    assert_eq!(
        second, expected,
        "a resumed submission re-sealed without its member blocks"
    );
    pool.release(&mut assembly);
}

#[test]
fn an_unsealed_assembly_does_not_poison_the_next_frame() {
    let abandoned = frame(&[8192, 8192]);
    let mut pool = pool(2);
    // The crash point: the member copies were dispatched, the frame was never
    // sealed and never submitted, then the coordinator dropped the assembly.
    let assembly = pool.dispatch(&abandoned);
    assert!(assembly.is_lane(), "the test needs a lane-backed assembly");
    drop(assembly);

    let next = frame(&[8192, 8192]);
    let expected = reference(&next);
    let mut assembly = pool.dispatch(&next);
    // Waiting for this frame's blocks also recycles the abandoned stage's.
    pool.collect(&mut assembly, deadline()).unwrap();
    let mut encoded = vec![0u8; next.len()];
    pool.seal(&next, &mut assembly, &mut encoded).unwrap();
    assert!(
        assembly.used_blocks(),
        "the seal took the inline path instead of the placement path"
    );
    assert_eq!(
        encoded, expected,
        "a block of the abandoned assembly was read as a member of the next frame"
    );
    pool.release(&mut assembly);
    assert!(
        pool.blocks.len() <= LANE_MEMBERS_MAX,
        "the block pool grew to {} after an abandoned assembly",
        pool.blocks.len()
    );
}

#[test]
fn a_full_lane_queue_copies_inline_and_stays_bounded() {
    let group = frame(&[4096; 4]);
    let expected = reference(&group);
    // One lane whose job channel no thread drains: every slot stays full, so
    // dispatch is deterministic. The test thread then plays the lane, instead
    // of racing a real copy thread that could drain the queue first.
    let (jobs_tx, jobs_rx) = std::sync::mpsc::sync_channel(LANE_JOB_DEPTH);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(READY_DEPTH);
    let idle = std::thread::spawn(|| {});
    let mut handmade = LeasedLanes::default();
    handmade.lanes.push(Lane {
        jobs: jobs_tx,
        handle: idle,
    });
    handmade.ready = Some(ready_rx);

    let mut assembly = handmade.dispatch(&group);
    assert_eq!(
        assembly.lane_jobs(),
        LANE_JOB_DEPTH as u64,
        "a lane with every job slot full took {} members",
        assembly.lane_jobs()
    );
    assert_eq!(
        assembly.inline_jobs(),
        (group.batches().len() - LANE_JOB_DEPTH) as u64,
        "a full lane did not copy the remaining members inline"
    );

    // Play the lane: fill and return both jobs the test holds.
    for _ in 0..LANE_JOB_DEPTH {
        let job = jobs_rx.recv().unwrap();
        assert_eq!(
            job.block.len(),
            live_member_block_len(&group.batches()[usize::from(job.member)])
        );
        ready_tx
            .send(LaneDone {
                stage: job.stage,
                member: job.member,
                block: fill_block(job.block, &job.encoded, job.encoded_crc),
            })
            .unwrap();
    }
    handmade.collect(&mut assembly, deadline()).unwrap();
    let mut encoded = vec![0u8; group.len()];
    handmade.seal(&group, &mut assembly, &mut encoded).unwrap();
    assert!(
        assembly.used_blocks(),
        "the mixed frame did not place its returned lane blocks"
    );
    assert_eq!(encoded, expected, "the mixed inline/lane frame differs");
    let mut copies = assembly.lane_jobs() + assembly.inline_jobs();
    handmade.release(&mut assembly);

    // A real lane then runs repeated frames; the pool stays bounded.
    let mut real = pool(1);
    for _ in 0..16 {
        let mut assembly = real.dispatch(&group);
        copies += assembly.lane_jobs() + assembly.inline_jobs();
        real.collect(&mut assembly, deadline()).unwrap();
        let mut encoded = vec![0u8; group.len()];
        real.seal(&group, &mut assembly, &mut encoded).unwrap();
        assert!(
            assembly.used_blocks(),
            "a repeated frame took the inline path"
        );
        real.release(&mut assembly);
    }
    assert!(
        real.blocks.len() <= LANE_MEMBERS_MAX,
        "the block pool grew to {} under repeated frames",
        real.blocks.len()
    );
    assert_eq!(
        copies,
        17 * group.batches().len() as u64,
        "a dispatch lost a member copy"
    );
}

#[test]
fn shutdown_joins_the_lanes_and_the_next_frame_copies_inline() {
    let mut pool = pool(2);
    assert!(pool.started(), "two lanes did not start");
    pool.shutdown();
    assert!(!pool.started(), "shutdown left a lane running");
    let group = frame(&[8192, 8192]);
    let assembly = pool.dispatch(&group);
    assert!(
        !assembly.is_lane(),
        "an absent pool still reported a lane-backed assembly"
    );
    assert_eq!(
        assembly.inline_jobs(),
        2,
        "an absent pool did not copy every member inline"
    );
}

fn report(arm: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    let rank = |numerator: usize, denominator: usize| {
        samples[samples.len() * numerator / denominator % samples.len()]
    };
    println!(
        "{arm}: n={} p50={:?} p90={:?} p99={:?} max={:?}",
        samples.len(),
        rank(50, 100),
        rank(90, 100),
        rank(99, 100),
        samples[samples.len() - 1]
    );
}

/// In-process cost of one frame's ordering-thread copy work.
///
/// Three arms over the same 16 KiB frame (two 8 KiB members, the smallest
/// shape a lane serves under `LANE_MIN_BYTES`):
///
/// - **c_seq**: the ordering thread's own work, `seal` over blocks a lane
///   already returned: place the blocks, write the headers, compute the frame
///   CRC. This is the gate (`c_seq <= 6 µs`), and it excludes the wait because
///   the design overlapped that wait with the assembler's receipt work.
/// - **dispatch+seal, cold lane**: the same call starting from `dispatch`, so it
///   includes the lane wake. Reported for honesty: without cross-frame
///   pipelining this wait is not overlapped, and it is why S4 alone is not a
///   throughput change.
/// - **inline**: `LiveFrame::encode_into` with no lane, the fallback.
#[test]
#[ignore = "explicit in-process copy measurement; run with --release --nocapture"]
fn leased_copy_seal_cost() {
    assert!(
        !cfg!(debug_assertions),
        "run this ignored measurement with --release"
    );
    const SAMPLES: usize = 4000;
    let group = frame(&[8192, 8192]);
    assert!(
        group.len() >= LANE_MIN_BYTES,
        "the measured frame must pass the byte threshold: {}",
        group.len()
    );
    let mut buffer = vec![0u8; group.len()];

    // Arm 1: the ordering thread's own seal work, blocks already returned.
    let mut lanes = pool(4);
    let mut settled = lanes.dispatch(&group);
    lanes.collect(&mut settled, deadline()).unwrap();
    let mut c_seq = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        lanes.seal(&group, &mut settled, &mut buffer).unwrap();
        c_seq.push(started.elapsed());
    }
    lanes.release(&mut settled);

    // Arm 2: the same frame from dispatch, including the lane wake.
    let mut cold = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        let mut assembly = lanes.dispatch(&group);
        // No collect: this is what the frame path pays, and it falls back to
        // the inline encode when the lane has not returned its blocks yet.
        lanes.seal(&group, &mut assembly, &mut buffer).unwrap();
        cold.push(started.elapsed());
        lanes.release(&mut assembly);
    }

    // Arm 3: no lane, the inline fallback.
    let mut inline_samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        group.encode_into(&mut buffer).unwrap();
        inline_samples.push(started.elapsed());
    }

    report("c_seq (seal over returned blocks)", &mut c_seq);
    report("dispatch+seal, cold lane", &mut cold);
    report("inline encode_into", &mut inline_samples);
    let p50 = c_seq[SAMPLES / 2];
    assert!(
        p50 <= Duration::from_micros(6),
        "the ordering-thread per-frame copy cost measured {p50:?} at p50, over the 6 µs gate"
    );
}
