//! The Sui adapter's commit gate: a flush stops no commit, the commit stage is
//! timed only while a write sample is armed, and a disarm never overlaps a
//! commit in flight.

use super::FramePacking;
use super::pipeline_tests::Fixture;
use crate::distributed::sui::Db;
use crate::distributed::tcp::HeldWrite;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeyType};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

fn one_owner(name: &str) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new(name).expect("scratch directory"),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| {
            // No lag poll during a test: only a flush makes the cut advance.
            config.durable_cut.lag_ms = 60_000;
            // One write command per frame, so a test can withhold one frame's
            // completion.
            config.frame_packing = Some(FramePacking::Off);
        },
        |_| {},
    )
}

fn open(fixture: &Fixture) -> Arc<Db> {
    Db::open_remote_local_fixture(
        &fixture.temp.path().join("authority"),
        fixture.shape.clone(),
        fixture.config.clone(),
    )
    .expect("open the fixture database")
}

fn counters(db: &Db) -> BTreeMap<&'static str, u64> {
    let mut counters = BTreeMap::new();
    db.visit_timing_metrics(|name, value| {
        counters.insert(name, value);
    });
    counters
}

#[test]
fn commits_go_on_while_a_flush_waits_for_the_durable_cut() {
    let fixture = one_owner("sui-flush-gate");
    let db = open(&fixture);
    let ks = db.ks("root");
    db.insert(ks, 1u32.to_be_bytes().to_vec(), vec![1])
        .expect("write before the flush");
    let remote = db.remote_for_test();
    remote.write_core().wait_settled().expect("settled");
    let covered = remote.published_cut().expect("published cut");
    let address = remote
        .write_core()
        .durable_receipt(covered.sequence - 1)
        .expect("receipt")
        .appended()
        .address();
    // The flush waits on the owner persist this pauses.
    let log = fixture.nodes[0].log_for_test(covered.epoch);
    let (entered, resume) = log.pause_persist_covering(address.offset + u64::from(address.len));
    thread::scope(|scope| {
        let flush = scope.spawn(|| db.flush());
        entered
            .recv_timeout(PROGRESS_CAP)
            .expect("the flush nudged the owner into its pause");
        let (done_tx, done) = mpsc::channel();
        let db = &db;
        let writer = scope.spawn(move || {
            let _ = done_tx.send(db.insert(ks, 2u32.to_be_bytes().to_vec(), vec![2]));
        });
        let committed = done.recv_timeout(PROGRESS_CAP);
        let flush_waited = !flush.is_finished();
        // Release before asserting, so a failure cannot strand the threads.
        resume.send(()).expect("release the owner persist");
        writer.join().expect("writer thread");
        committed
            .expect("a commit completes while the flush waits")
            .expect("commit");
        assert!(flush_waited, "the flush was still waiting");
        flush.join().expect("flush thread").expect("flush");
    });
    assert!(
        remote.hybrid_table().cuts().durable() >= covered,
        "the write that returned before the flush is durable after it",
    );
    db.wait_for_background_threads_to_finish()
        .expect("shutdown");
}

#[test]
fn the_commit_stage_is_timed_only_while_a_write_profile_is_armed() {
    let fixture = one_owner("sui-commit-timers");
    let db = open(&fixture);
    let ks = db.ks("root");
    let insert = |key: u32| {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![1])
            .expect("commit");
    };
    insert(1);
    let idle = counters(&db);
    assert_eq!(idle["write_commit_calls"], 1, "every commit is counted");
    assert_eq!(idle["write_commit_ns"], 0, "no clock while disarmed");

    db.arm_write_profile(16).expect("arm");
    insert(2);
    let armed = counters(&db);
    assert_eq!(armed["write_commit_calls"], 2);
    assert!(armed["write_commit_ns"] > 0, "an armed commit is timed");

    db.finish_write_profile().expect("disarm");
    insert(3);
    let disarmed = counters(&db);
    assert_eq!(disarmed["write_commit_calls"], 3);
    assert_eq!(
        disarmed["write_commit_ns"], armed["write_commit_ns"],
        "no clock after the disarm",
    );
    db.wait_for_background_threads_to_finish()
        .expect("shutdown");
}

#[test]
fn a_refused_timeline_arm_keeps_commits_on_the_gate() {
    let fixture = one_owner("sui-arm-refused");
    let db = open(&fixture);
    let ks = db.ks("root");
    db.arm_write_timeline(4, 1).expect("arm");
    db.arm_write_timeline(4, 1)
        .expect_err("the timeline is armed already");
    db.insert(ks, 1u32.to_be_bytes().to_vec(), vec![1])
        .expect("commit");
    assert_eq!(
        counters(&db)["write_gate_wait_calls"],
        1,
        "the commit took its shard: the first sample is still armed",
    );
    db.finish_write_timeline().expect("disarm");
    db.wait_for_background_threads_to_finish()
        .expect("shutdown");
}

#[test]
fn a_timeline_disarm_does_not_overlap_a_commit_in_flight() {
    let fixture = one_owner("sui-arm-gate");
    let db = open(&fixture);
    let ks = db.ks("root");
    db.arm_write_timeline(1, 1).expect("arm");
    let (hold, reaped) = {
        let mut client = db.remote_for_test().write_core().clients[0].client.lock();
        let hold = client.leased_test_hold(HeldWrite::Frame(0));
        (hold, client.leased_test_reaped_writes())
    };
    thread::scope(|scope| {
        let writer = scope.spawn(|| db.insert(ks, 1u32.to_be_bytes().to_vec(), vec![1]));
        let deadline = Instant::now() + PROGRESS_CAP;
        while db.remote_for_test().write_core().clients[0]
            .client
            .lock()
            .leased_test_reaped_writes()
            == reaped
        {
            assert!(
                Instant::now() < deadline,
                "the commit never reached the owner"
            );
            thread::yield_now();
        }
        let disarm = db.finish_write_timeline_until(Instant::now() + Duration::from_millis(50));
        db.remote_for_test().write_core().clients[0]
            .client
            .lock()
            .leased_test_release(hold);
        writer.join().expect("writer thread").expect("commit");
        let refused = format!("{:?}", disarm.map(|_| ()).expect_err("the disarm waits"));
        assert!(
            refused.contains("gate deadline expired"),
            "the commit in flight holds off the disarm: {refused}"
        );
    });
    db.wait_for_background_threads_to_finish()
        .expect("shutdown");
}
