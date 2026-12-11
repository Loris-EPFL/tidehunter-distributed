//! The two read-visibility modes (`RemoteDatabaseConfig::visibility`), driven
//! through the real caller, owner-worker, actor and read paths.
//!
//! `native` acknowledges a batch from its own slot outcome and lets a live read
//! see any inserted batch, so a stalled owner delays only its own callers.
//! `global_prefix` keeps the earlier contract: a live read sees the contiguous
//! published prefix and an acknowledgement waits for it. Every test here pins an
//! ordering, never a duration.

use super::*;
use crate::distributed::remote_db::{ConcurrentRemoteDatabase, VisibilityMode};
use crate::index::index_format::IndexIterCaches;

fn with_visibility(fixture: &Fixture, visibility: VisibilityMode) -> RemoteDatabase {
    let mut config = fixture.config.clone();
    config.visibility = visibility;
    fixture.try_open_with(config).expect("open the fixture")
}

/// `native`: an independent batch publishes beyond a hole and its writer is
/// acknowledged without waiting for the earlier owner, and a live read sees it.
/// `global_prefix`: the same state publishes but the read stays below the floor.
#[test]
fn the_visibility_mode_decides_what_a_batch_beyond_a_hole_shows() {
    for visibility in [VisibilityMode::Native, VisibilityMode::GlobalPrefix] {
        let fixture = Fixture::new();
        let mut db = with_visibility(&fixture, visibility);
        let core = Arc::clone(&db.core);
        let (hook, handed, resume) = gate();
        core.test_hooks.lock().before_publish = Some(hook);
        let earlier = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1)]);
        handed.recv_timeout(WAIT).unwrap();
        assert_eq!(core.published_next(), 0, "the held owner keeps the head");
        let later = spawn_write(&core, fixture.operation(1, 2), vec![put(2, 2)]);
        wait_for("the independent batch published beyond the hole", || {
            core.sequencer.resolution(1) == Some(Resolution::Published)
        });
        assert_eq!(
            core.published_next(),
            0,
            "a published set is not a prefix: the floor must not cross the hole"
        );
        // The later batch is inserted in both modes; only the live cut differs.
        let later_acked = match visibility {
            VisibilityMode::Native => {
                let acked = later
                    .recv_timeout(WAIT)
                    .expect("native: the later caller returns")
                    .expect("native: the later write publishes");
                assert_eq!(
                    acked,
                    version(&core, 1),
                    "native: the acknowledgement is the batch's own outcome"
                );
                assert_eq!(
                    value(&mut db, 2),
                    Some(vec![2; 32]),
                    "native: a live read resolves beyond the global floor"
                );
                if let Some(counters) = &core.publication_counters {
                    assert!(
                        counters.native_ack_wait_avoided_count() > 0,
                        "native: the acknowledgement must record its skipped floor wait"
                    );
                }
                true
            }
            VisibilityMode::GlobalPrefix => {
                assert!(
                    matches!(later.try_recv(), Err(mpsc::TryRecvError::Empty)),
                    "global_prefix: the acknowledgement waits for the published prefix"
                );
                assert_eq!(
                    value(&mut db, 2),
                    None,
                    "global_prefix: a live read stops at the published prefix"
                );
                false
            }
        };
        assert_eq!(
            value(&mut db, 1),
            None,
            "the held batch is not inserted in either mode"
        );
        resume.send(()).unwrap();
        assert_eq!(
            earlier.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 0)
        );
        if !later_acked {
            assert_eq!(
                later.recv_timeout(WAIT).unwrap().unwrap(),
                version(&core, 1)
            );
        }
        // Settle first: `published_next` is the tracker's cursor, which a
        // parallel mode advances in batches, so it can lag the acknowledged
        // writes this assert samples.
        core.wait_settled().unwrap();
        assert_eq!(core.published_next(), 2);
        assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
        assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
        drop(core);
        db.shutdown().unwrap();
    }
}

/// The dependency registry keeps same-key order in both modes: the later
/// version on another owner cannot insert while its predecessor is
/// unpublished, so a live read (which resolves the inserted index) never sees
/// the newer value first.
#[test]
fn a_same_key_write_does_not_become_visible_before_its_predecessor() {
    for visibility in [VisibilityMode::Native, VisibilityMode::GlobalPrefix] {
        let fixture = Fixture::new();
        let mut db = with_visibility(&fixture, visibility);
        let core = Arc::clone(&db.core);
        let (hook, handed, resume) = gate();
        core.test_hooks.lock().before_publish = Some(hook);
        let first = spawn_write(&core, fixture.operation(0, 1), vec![put(7, 1)]);
        handed.recv_timeout(WAIT).unwrap();
        // Same key, a different owner: allocation records the earlier writer as
        // a predecessor, and publication refuses the insert until it resolves.
        let second = spawn_write(&core, fixture.operation(1, 2), vec![put(7, 2)]);
        wait_for("the dependent batch was handed to the actor", || {
            core.sequencer.resolution(1) == Some(Resolution::Durable)
        });
        assert_eq!(
            value(&mut db, 7),
            None,
            "neither version is visible while the predecessor is unpublished"
        );
        resume.send(()).unwrap();
        assert_eq!(
            first.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 0)
        );
        assert_eq!(
            second.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 1)
        );
        assert_eq!(
            value(&mut db, 7),
            Some(vec![2; 32]),
            "the later version is the one visible after both publish"
        );
        // Monotonic: once the newer version is visible, later reads keep it.
        for _ in 0..3 {
            assert_eq!(
                value(&mut db, 7),
                Some(vec![2; 32]),
                "a live read must not regress to an older version"
            );
        }
        drop(core);
        db.shutdown().unwrap();
    }
}

/// A batch is atomic for a live reader. One batch writes two keys and deletes
/// a third that has a value; the insert is paused after the first member. The
/// delete member has no position to compare, so it is the variant a
/// position-keyed fence would miss.
///
/// `native`: the read of the deleted key observes the in-progress insert (the
/// fence counter proves it) and does not return a value until the insert
/// finishes; then it sees the whole batch, delete included. `global_prefix`:
/// the read answers the pre-batch value at once, because the cut excludes the
/// whole batch. Neither returns half a batch.
#[test]
fn a_live_read_never_returns_half_of_an_inserted_batch() {
    for visibility in [VisibilityMode::Native, VisibilityMode::GlobalPrefix] {
        let fixture = Fixture::new();
        let db = with_visibility(&fixture, visibility);
        let core = Arc::clone(&db.core);
        let table = Arc::clone(&core.table);
        let db = Arc::new(ConcurrentRemoteDatabase::new(db).expect("share the database"));
        // A pre-batch value for key 2, so the fenced batch's delete member has
        // a cached put to hide (the fence must cover a tombstone too: it has
        // no position to compare).
        core.write(fixture.operation(0, 0), vec![put(2, 9)], None)
            .expect("the pre-batch value publishes");
        let (entered, resume) = table.pause_after_member(0);
        let write = spawn_write(
            &core,
            fixture.operation(0, 1),
            vec![
                put(1, 1),
                Mutation::Delete {
                    keyspace: KeySpace(0),
                    key: 2u32.to_be_bytes().to_vec().into(),
                },
                put(3, 3),
            ],
        );
        entered.recv_timeout(WAIT).unwrap();
        assert!(
            matches!(write.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "the insert is paused"
        );
        let (sender, receiver) = mpsc::sync_channel(1);
        let reader = {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                let answer = db
                    .get(KeySpace(0), &2u32.to_be_bytes())
                    .map(|value| value.map(|value| value.to_vec()));
                let _ = sender.send(answer);
            })
        };
        match visibility {
            VisibilityMode::Native => {
                // The fence counter is the reader's observed progress: it
                // reached the insert fence, so a partial answer would have
                // been available already.
                wait_for("the reader observed the in-progress insert", || {
                    table.fence_reresolve_count() > 0
                });
                assert!(
                    matches!(receiver.try_recv(), Err(mpsc::TryRecvError::Empty)),
                    "native: a live read returned a value from a half-inserted batch"
                );
            }
            VisibilityMode::GlobalPrefix => {
                assert_eq!(
                    receiver.recv_timeout(WAIT).unwrap().unwrap(),
                    Some(vec![9; 32]),
                    "global_prefix: the read answers the pre-batch state"
                );
            }
        }
        resume.send(()).unwrap();
        if matches!(visibility, VisibilityMode::Native) {
            assert_eq!(
                receiver.recv_timeout(WAIT).unwrap().unwrap(),
                None,
                "native: the read resolves once the whole batch is inserted, delete included"
            );
        }
        reader.join().unwrap();
        assert_eq!(
            write.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 1)
        );
        // The batch became visible whole: the put and the delete together.
        assert_eq!(
            db.get(KeySpace(0), &1u32.to_be_bytes())
                .unwrap()
                .map(|value| value.to_vec()),
            Some(vec![1; 32])
        );
        assert!(
            db.get(KeySpace(0), &2u32.to_be_bytes()).unwrap().is_none(),
            "the delete member is visible with its batch"
        );
        assert_eq!(
            db.get(KeySpace(0), &3u32.to_be_bytes())
                .unwrap()
                .map(|value| value.to_vec()),
            Some(vec![3; 32])
        );
        drop(core);
        let db = Arc::try_unwrap(db).map_err(|_| ()).expect("last handle");
        db.shutdown().unwrap();
    }
}

/// A checkpoint pins the global published floor in both modes: a batch whose
/// insert overlapped the pin is not part of the view, even after it publishes.
#[test]
fn a_checkpoint_pinned_mid_insert_excludes_the_whole_batch() {
    for visibility in [VisibilityMode::Native, VisibilityMode::GlobalPrefix] {
        let fixture = Fixture::new();
        let mut db = with_visibility(&fixture, visibility);
        let core = Arc::clone(&db.core);
        let table = Arc::clone(&core.table);
        let (entered, resume) = table.pause_after_member(0);
        let write = spawn_write(&core, fixture.operation(0, 1), vec![put(1, 1), put(2, 2)]);
        entered.recv_timeout(WAIT).unwrap();
        let (cut, latch) = table.pin_checkpoint();
        resume.send(()).unwrap();
        assert_eq!(
            write.recv_timeout(WAIT).unwrap().unwrap(),
            version(&core, 0)
        );
        // Live reads see the batch now; the pinned view does not.
        assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
        assert_eq!(value(&mut db, 2), Some(vec![2; 32]));
        for key in [1u32, 2] {
            assert!(
                table
                    .get_value(KeySpace(0), &key.to_be_bytes(), cut)
                    .unwrap()
                    .is_none(),
                "a pinned cut must not cover a batch inserted after it was sampled"
            );
        }
        // The latched iterator walks the same pinned cut: it sees no row.
        let mut caches = IndexIterCaches::new();
        let mut cell = table.ks_desc(KeySpace(0)).first_cell();
        let mut previous = None;
        let mut rows = 0usize;
        while let Some(entry) = table
            .next_entry(
                KeySpace(0),
                cell,
                previous,
                &None,
                false,
                &mut caches,
                Some(cut),
            )
            .unwrap()
        {
            cell = entry.cell.expect("an index entry names its cell");
            previous = Some(entry.key);
            rows += 1;
        }
        assert_eq!(
            rows, 0,
            "a held checkpoint iterator must not cover a batch inserted after the pin"
        );
        drop(latch);
        drop(core);
        db.shutdown().unwrap();
    }
}
