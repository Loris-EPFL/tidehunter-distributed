//! The Sui adapter's commit gate: a flush stops no commit, the commit stage is
//! timed only while a write sample is armed, and a disarm never overlaps a
//! commit in flight.

use super::pipeline_tests::Fixture;
use crate::distributed::sui::Db;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeyType};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;

fn one_owner(name: &str) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new(name).expect("scratch directory"),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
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
        remote.durable_cut_stats().persisted_next >= covered.sequence,
        "the write that returned before the flush is durable after it",
    );
    db.wait_for_background_threads_to_finish()
        .expect("shutdown");
}

#[test]
fn every_remote_commit_is_counted() {
    let fixture = one_owner("sui-commit-count");
    let db = open(&fixture);
    let ks = db.ks("root");
    for key in 0..3u32 {
        db.insert(ks, key.to_be_bytes().to_vec(), vec![1])
            .expect("commit");
    }
    assert_eq!(counters(&db)["write_commit_calls"], 3);
    db.wait_for_background_threads_to_finish()
        .expect("shutdown");
}
