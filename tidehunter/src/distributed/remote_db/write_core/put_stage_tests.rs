//! Leased put stage accounting: a sampled put publishes one admission and one
//! ack from the caller and one encode, one submit and one completion from the
//! owner worker,
//! and a spent or disarmed budget records nothing. One budgeted put per case,
//! so every assertion is an exact count, never a timing.

use super::core::WriteCore;
use crate::distributed::codec::Mutation;
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounts;
use crate::distributed::remote_db::{FramePacking, RemoteDatabase};
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::key_shape::KeySpace;
use std::sync::{Arc, Barrier};

/// The five stage sample counters and their sums, in the order the assertions
/// name them: admission, encode, submit, completion, ack. Admission and ack are
/// per put (the caller's token); encode, submit and completion are per frame
/// that carries the token.
const STAGES: [&str; 5] = ["admission", "encode", "submit", "completion", "ack"];

fn stages(counts: &LiveNvmeCounts) -> [(u64, u64); 5] {
    [
        (
            counts.leased_put_admission_samples,
            counts.leased_put_admission_ns,
        ),
        (
            counts.leased_put_encode_samples,
            counts.leased_put_encode_ns,
        ),
        (
            counts.leased_put_submit_samples,
            counts.leased_put_submit_ns,
        ),
        (
            counts.leased_put_completion_samples,
            counts.leased_put_completion_ns,
        ),
        (counts.leased_put_ack_samples, counts.leased_put_ack_ns),
    ]
}

fn counts(core: &WriteCore) -> LiveNvmeCounts {
    core.live_metrics
        .as_ref()
        .expect("the fixture registers live metrics")
        .snapshot()
        .counts
}

fn delta(before: [(u64, u64); 5], after: [(u64, u64); 5]) -> [(u64, u64); 5] {
    std::array::from_fn(|index| {
        (
            after[index].0 - before[index].0,
            after[index].1 - before[index].1,
        )
    })
}

/// These tests pin the block-layout put stage accounting. Native frames default
/// to packed pages, whose submissions are covered by the packed tests.
fn fixture() -> Fixture {
    let mut fixture = Fixture::new();
    fixture.config.frame_packing = Some(FramePacking::Off);
    fixture
}

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn write_once(db: &RemoteDatabase, fixture: &Fixture, key: u32) {
    db.write_batch(
        fixture.operation(0, u64::from(key)),
        vec![put(key, key as u8)],
    )
    .unwrap();
}

/// A sampled put splits into the caller's admission and ack and the owner
/// worker's encode, submit and completion, each recorded exactly once and
/// non-zero.
#[test]
fn a_sampled_put_records_each_stage_once() {
    let mut fixture = fixture();
    // Arming the write profile arms the leased put stage budget at open.
    fixture.config.write_profile_limit = 4;
    let db = fixture.open();
    let before = stages(&counts(&db.core));
    write_once(&db, &fixture, 1);
    let recorded = delta(before, stages(&counts(&db.core)));
    for (index, name) in STAGES.iter().enumerate() {
        assert_eq!(
            recorded[index].0, 1,
            "{name}: one put records exactly one sample"
        );
        assert!(
            recorded[index].1 > 0,
            "{name}: the recorded span of a real put is non-zero"
        );
    }
    db.shutdown().unwrap();
}

/// The default open arms no budget, so an ordinary put pays one relaxed load
/// per stage check and records nothing.
#[test]
fn a_disarmed_budget_records_no_stage() {
    let fixture = fixture();
    assert_eq!(
        fixture.config.write_profile_limit, 0,
        "the fixture opens with the stage budget disarmed"
    );
    let db = fixture.open();
    let before = stages(&counts(&db.core));
    write_once(&db, &fixture, 1);
    assert_eq!(
        stages(&counts(&db.core)),
        before,
        "a disarmed stage budget records nothing"
    );
    db.shutdown().unwrap();
}

/// The budget bounds the samples: with one sampled put, the next two puts
/// record no stage even though they are written.
#[test]
fn a_spent_budget_stops_sampling() {
    let mut fixture = fixture();
    fixture.config.write_profile_limit = 1;
    let db = fixture.open();
    let before = stages(&counts(&db.core));
    for key in 1..=3u32 {
        write_once(&db, &fixture, key);
    }
    let recorded = delta(before, stages(&counts(&db.core)));
    for (index, name) in STAGES.iter().enumerate() {
        assert_eq!(
            recorded[index].0, 1,
            "{name}: exactly the one budgeted put is sampled"
        );
    }
    db.shutdown().unwrap();
}

/// The put token is taken at write entry, so concurrent callers cannot
/// overshoot a budget of one, and the token travels with the put's batch to the
/// frame that submits it: all five stages describe that one put.
#[test]
fn a_concurrent_budget_of_one_samples_exactly_one_put() {
    const WRITERS: u32 = 4;
    let mut fixture = fixture();
    fixture.config.write_profile_limit = 1;
    let db = Arc::new(fixture.open());
    let before = stages(&counts(&db.core));
    let operations = (0..WRITERS)
        .map(|writer| fixture.operation(0, u64::from(writer) + 10))
        .collect::<Vec<_>>();
    let barrier = Arc::new(Barrier::new(WRITERS as usize));
    let writers = (0..WRITERS)
        .map(|writer| {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let operation = operations[writer as usize];
            std::thread::spawn(move || {
                barrier.wait();
                db.write_batch(operation, vec![put(writer, writer as u8)])
                    .unwrap();
            })
        })
        .collect::<Vec<_>>();
    for writer in writers {
        writer.join().expect("a writer thread completed");
    }
    let recorded = delta(before, stages(&counts(&db.core)));
    for (index, name) in STAGES.iter().enumerate() {
        assert_eq!(
            recorded[index].0, 1,
            "{name}: exactly the one budgeted put is sampled, whatever the concurrency"
        );
        assert!(
            recorded[index].1 > 0,
            "{name}: the recorded span of a real put is non-zero"
        );
    }
    db.shutdown().unwrap();
}

/// Finishing the write profile disarms the stage timers before the budget is
/// spent, so a later case cannot pay for a stage it does not report.
#[test]
fn finishing_the_write_profile_disarms_the_stage_timers() {
    let fixture = fixture();
    let db = fixture.open();
    db.arm_write_profile(4).unwrap();
    let before = stages(&counts(&db.core));
    write_once(&db, &fixture, 1);
    db.finish_write_profile().unwrap();
    let sampled = delta(before, stages(&counts(&db.core)));
    write_once(&db, &fixture, 2);
    let recorded = delta(before, stages(&counts(&db.core)));
    assert_eq!(
        sampled, recorded,
        "a put after `finish_write_profile` records no stage"
    );
    for (index, name) in STAGES.iter().enumerate() {
        assert_eq!(recorded[index].0, 1, "{name}: the armed put is sampled");
    }
    db.shutdown().unwrap();
}
