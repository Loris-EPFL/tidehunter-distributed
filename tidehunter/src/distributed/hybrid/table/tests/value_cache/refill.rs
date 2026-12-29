//! Refills and live reads that race writes.

use super::*;

/// Publishes key 1 and then key 2, which evicts key 1 from the one-entry
/// cache, and flushes both out of memory; then resolves key 1 from disk, as a
/// live read does.
fn resolved_from_disk(fixture: &Cached) -> (VersionPosition, LevelStamp) {
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.publish(RecordKind::Put, 2, 3, b"two");
    fixture.table.advance_applied(version(4));
    fixture.flush_to_unloaded(version(4));
    let mut stamp = LevelStamp::new();
    let resolved = fixture
        .table
        .resolve_value_stamped(
            fixture.ks(),
            &[1; 4],
            fixture.table.live_cut(),
            Some(&mut stamp),
        )
        .expect("resolve");
    let Some(ResolvedValue::Position(position)) = resolved else {
        panic!("key 1 is only on disk, got {resolved:?}");
    };
    assert!(!stamp.is_empty(), "the walk took a stamp");
    (position, stamp)
}

fn refill_one(fixture: &Cached, position: VersionPosition, stamp: &LevelStamp) {
    let key = Bytes::from_static(&[1; 4]);
    fixture.table.refill_resolved(
        fixture.ks(),
        key.clone(),
        position,
        stamp,
        key,
        Bytes::from_static(b"one"),
    );
}

/// As native's read, a refill also caches the value of a key that only the
/// on-disk index holds.
#[test]
fn a_refill_of_a_disk_only_key_fills_the_cache() {
    let fixture = Cached::new("hybrid-cache-refill-disk", 1, 1);
    let (position, stamp) = resolved_from_disk(&fixture);
    refill_one(&fixture, position, &stamp);
    assert_eq!(fixture.value_now(1).as_deref(), Some(&b"one"[..]));
}

/// The order resolve, newer write, refill fills nothing, also when the newer
/// write was flushed and left memory before the refill.
#[test]
fn a_refill_after_a_newer_write_of_a_disk_only_key_fills_nothing() {
    for flush in [false, true] {
        let fixture = Cached::new("hybrid-cache-refill-disk-race", 1, 1);
        let (position, stamp) = resolved_from_disk(&fixture);
        fixture.publish(RecordKind::Delete, 1, 5, b"");
        // A later put of key 2 evicts whatever key 1 has in the cache.
        fixture.publish(RecordKind::Put, 2, 6, b"two");
        fixture.table.advance_applied(version(7));
        if flush {
            fixture.flush_to_unloaded(version(7));
        }
        refill_one(&fixture, position, &stamp);
        assert!(
            fixture.lookup(1, fixture.table.live_cut()).is_none(),
            "the deleted key stays deleted (flushed: {flush})"
        );
    }
}

/// A live read answers from the value cache alone, so the cache must never hold
/// a value older than a put that returned, also while a fetch of a superseded
/// position refills it.
#[test]
fn a_live_read_never_returns_a_value_older_than_a_returned_put() {
    const LAST: u64 = 2_002;
    let fixture = Cached::new("hybrid-cache-live-refill-race", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, &2u64.to_be_bytes());
    fixture.table.advance_applied(version(3));
    let ks = fixture.ks();
    let visible = AtomicU64::new(2);
    // A writer that panics stops `visible`; the loops must still end.
    let deadline = Instant::now() + PROGRESS_CAP;
    std::thread::scope(|scope| {
        let (fixture, visible) = (&fixture, &visible);
        scope.spawn(move || {
            for sequence in 3..=LAST {
                fixture.publish(RecordKind::Put, 1, sequence, &sequence.to_be_bytes());
                // Release pairs with the readers' Acquire: a reader that sees
                // `sequence` sees its publication.
                visible.store(sequence, Ordering::Release);
            }
        });
        scope.spawn(move || {
            let key = Bytes::from_static(&[1; 4]);
            loop {
                let returned = visible.load(Ordering::Acquire);
                // The fetch of a put this one superseded completes late.
                let old = returned - 1;
                fixture.table.refill_value(
                    ks,
                    key.clone(),
                    position(old, 1_000),
                    key.clone(),
                    Bytes::copy_from_slice(&old.to_be_bytes()),
                );
                if returned == LAST {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the writer stopped at {returned}"
                );
            }
        });
        scope.spawn(move || {
            loop {
                let returned = visible.load(Ordering::Acquire);
                let seen = match fixture.lookup(1, fixture.table.live_cut()) {
                    Some(ResolvedValue::Resident { value, .. }) => {
                        u64::from_be_bytes(value.as_ref().try_into().expect("eight bytes"))
                    }
                    Some(ResolvedValue::Position(position)) => position.batch().sequence,
                    None => panic!("the key is always present"),
                };
                assert!(
                    seen >= returned,
                    "a live read after put {returned} returned {seen}",
                );
                if returned == LAST {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the writer stopped at {returned}"
                );
            }
        });
    });
}

/// Publication writes the overlay and the LRU under one row lock, before it
/// advances the cut. A reader that has observed a later publication must never
/// see an older value afterwards, whether the cut-checked lookup answers from
/// the LRU or names the member the cut resolves.
#[test]
fn a_concurrent_overwrite_never_lets_a_later_read_return_the_old_value() {
    /// The sequence a lookup answer stands for: the value itself, or the batch
    /// the resolved member position was written by.
    fn sequence(found: Option<ResolvedValue>) -> u64 {
        match found {
            Some(ResolvedValue::Resident { value, .. }) => u64::from_be_bytes(
                value
                    .as_ref()
                    .try_into()
                    .expect("the fixture publishes eight-byte values"),
            ),
            Some(ResolvedValue::Position(position)) => position.batch().sequence,
            None => panic!("the key is present at every cut this test samples"),
        }
    }

    const LAST: u64 = 2_002;
    let fixture = Cached::new("hybrid-cache-race", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, &2u64.to_be_bytes());
    fixture.table.advance_applied(version(3));
    let visible = AtomicU64::new(2);
    let table = fixture.table.clone();
    let ks = fixture.ks();
    std::thread::scope(|scope| {
        let visible = &visible;
        let writer_table = table.clone();
        let writer = scope.spawn(move || {
            for sequence in 3..=LAST {
                let value = Bytes::copy_from_slice(&sequence.to_be_bytes());
                writer_table
                    .insert_published(
                        &[PublishedMutation {
                            keyspace: ks,
                            key: &[1; 4],
                            kind: RecordKind::Put,
                            position: position(sequence, sequence * 1_000),
                            value: Some(&value),
                        }],
                        64,
                    )
                    .expect("publish");
                writer_table.advance_applied(version(sequence + 1));
                // The value is already installed in the cell (insert precedes
                // the advance), so a reader that observes this floor and then
                // samples the cut must resolve at least this sequence.
                visible.store(sequence, Ordering::Release);
            }
        });
        let reader_table = table.clone();
        let reader = scope.spawn(move || {
            let mut last = 0u64;
            for _ in 0..10_000 {
                let floor = visible.load(Ordering::Acquire);
                // Latched: an unlatched cut behind the frontier may find its
                // version already dropped as superseded.
                let (cut, _latch) = reader_table.pin_checkpoint();
                let seen = sequence(reader_table.get_value(ks, &[1; 4], cut).expect("lookup"));
                assert!(
                    seen >= floor,
                    "a read at cut {cut:?} after observing publication {floor} returned {seen}",
                );
                assert!(seen >= last, "reads regressed from {last} to {seen}",);
                last = last.max(seen);
            }
        });
        writer.join().expect("the writer thread must not panic");
        reader.join().expect("the reader thread must not panic");
    });
    assert_eq!(
        fixture.value_now(1).as_deref(),
        Some(&LAST.to_be_bytes()[..]),
        "after the last publication every later read sees it",
    );
}

/// The native batch fence exists so a resolution that overlaps one batch's
/// insert cannot be answered from a *lower* cut: the publisher may insert a
/// later batch before an earlier one, and a cut at the earlier batch's sequence
/// would hide the newer, already-inserted value. This is the regression the
/// seqlock fence prevents.
///
/// Batch C writes key 9 at sequence 20 and is published first. A paused batch B
/// (sequence 10, keys 1 and 2) is staged but not committed. A live read of key
/// 9 must return immediately (it never waits for an uncommitted batch) with
/// C's resident value, and the value must not regress after B commits.
#[test]
fn an_unrelated_batch_insert_does_not_hide_a_newer_resident_value() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let fixture = Cached::new("hybrid-fence-unrelated-batch", 16, 1);
    let ks = fixture.ks();
    fixture.publish(RecordKind::Put, 9, 20, b"newer");
    let live = |key: u8| match fixture.lookup(key, fixture.table.live_cut()) {
        Some(ResolvedValue::Resident { value, .. }) => Some(value),
        Some(ResolvedValue::Position(found)) => panic!(
            "key {key} was not resident; the index named {}:{}",
            found.batch().epoch,
            found.batch().sequence
        ),
        None => None,
    };
    assert_eq!(live(9).as_deref(), Some(&b"newer"[..]));

    let (entered, resume) = fixture.table.pause_after_member(0);
    let writer = {
        let table = fixture.table.clone();
        thread::spawn(move || {
            let value = Bytes::copy_from_slice(b"b");
            let one = [1u8; 4];
            let two = [2u8; 4];
            let mutations = [
                PublishedMutation {
                    keyspace: ks,
                    key: &one,
                    kind: RecordKind::Put,
                    position: position(10, 1_000),
                    value: Some(&value),
                },
                PublishedMutation {
                    keyspace: ks,
                    key: &two,
                    kind: RecordKind::Put,
                    position: position(10, 2_000),
                    value: Some(&value),
                },
            ];
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(Duration::from_secs(30))
        .expect("the insert paused after staging its first shard group");

    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let reader = {
        let table = fixture.table.clone();
        thread::spawn(move || {
            let answer = table.get_value(ks, &[9; 4], table.live_cut());
            let _ = answer_tx.send(answer);
        })
    };
    let answer = answer_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the read answers without waiting for the uncommitted batch")
        .expect("lookup");
    match answer {
        Some(ResolvedValue::Resident { value, .. }) => {
            assert_eq!(
                value.as_ref(),
                b"newer",
                "the read must return the newer resident value, not a cut below the paused batch"
            );
        }
        Some(ResolvedValue::Position(found)) => panic!(
            "key 9 was not resident; the index named {}:{}",
            found.batch().epoch,
            found.batch().sequence
        ),
        None => panic!("the read answered from a cut below the paused batch"),
    }
    reader.join().expect("the reader joins");
    resume.send(()).expect("the insert resumes");
    writer
        .join()
        .expect("the insert thread joins")
        .expect("publish");
    assert_eq!(
        live(9).as_deref(),
        Some(&b"newer"[..]),
        "the value must not regress after the insert completes"
    );
    assert_eq!(live(1).as_deref(), Some(&b"b"[..]));
    assert_eq!(live(2).as_deref(), Some(&b"b"[..]));
}
