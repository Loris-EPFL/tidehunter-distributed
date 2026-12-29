//! Batches below the cut of the loaded region are read and not applied.

use super::*;

#[test]
fn batches_below_the_region_cut_are_read_and_not_yielded() {
    // The stream's floor is below the cut, so the owner page holds batches 1 and
    // 2 that the stored blobs already hold. Only the batch at the cut is the
    // tail.
    let a1 = batch(1, &[(KEY, b"a1")]);
    let a2 = batch(2, &[([2, 0, 0, 0], b"a2")]);
    let a3 = batch(3, &[([3, 0, 0, 0], b"a3")]);
    let tail_bytes = a3.encoded().len() as u64;
    let pages = ScriptedPages::new().page(0, 1, 0, vec![(a1, 0), (a2, 128), (a3, 256)], None);
    let source = source_at(pages, |_| true, &[front(0, 1, 0)], version(3)).expect("source");
    let (frames, outcome) = drain(source);
    assert_eq!(
        sequences(&frames),
        vec![3],
        "the cut itself is not below it"
    );
    assert_eq!(outcome.merged, 3);
    assert_eq!(outcome.below_cut_skipped, 2);
    assert_eq!(outcome.discarded, 0);
    assert_eq!(outcome.applied, Some(version(3)));
    assert_eq!(
        outcome.tail_bytes, tail_bytes,
        "only the batch at the cut counts as tail bytes"
    );
}

#[test]
fn without_the_region_cut_the_same_pages_yield_every_batch() {
    // Negative control for the test above: with no cut the source yields batches
    // 1 and 2 again. The cut is the only thing that keeps them out.
    let a1 = batch(1, &[(KEY, b"a1")]);
    let a2 = batch(2, &[([2, 0, 0, 0], b"a2")]);
    let a3 = batch(3, &[([3, 0, 0, 0], b"a3")]);
    let pages = ScriptedPages::new().page(0, 1, 0, vec![(a1, 0), (a2, 128), (a3, 256)], None);
    let source = source_at(pages, |_| true, &[front(0, 1, 0)], NO_CUT).expect("source");
    let (frames, outcome) = drain(source);
    assert_eq!(sequences(&frames), vec![1, 2, 3]);
    assert_eq!(outcome.below_cut_skipped, 0);
}

#[test]
fn the_cut_skip_follows_the_version_b_filter_and_the_relocated_check() {
    // Version B and the relocated check decide first, so their counters keep
    // their meaning for batches below the cut: batch 1 is refused by the
    // filter, batch 2 is a relocated copy, batch 3 is an ordinary batch below
    // the cut, batch 4 is the tail.
    let a1 = batch(1, &[(KEY, b"a1")]);
    let r2 = relocated_batch(2, &[(KEY, b"r2")]);
    let a3 = batch(3, &[([3, 0, 0, 0], b"a3")]);
    let a4 = batch(4, &[([4, 0, 0, 0], b"a4")]);
    let pages = ScriptedPages::new().page(
        0,
        1,
        0,
        vec![(a1, 0), (r2, 128), (a3, 256), (a4, 384)],
        None,
    );
    let source = source_at(
        pages,
        |version| version.sequence != 1,
        &[front(0, 1, 0)],
        version(4),
    )
    .expect("source");
    let (frames, outcome) = drain(source);
    assert_eq!(sequences(&frames), vec![4]);
    assert_eq!(outcome.discarded, 1, "the filter refusal is counted once");
    assert_eq!(outcome.relocated_skipped, 1);
    assert_eq!(outcome.below_cut_skipped, 1, "only the ordinary batch 3");
    assert_eq!(outcome.merged, 4);
}

/// A batch that deletes `key`.
fn delete_batch(sequence: u64, key: [u8; 4]) -> CompleteBatch {
    let shape = shape();
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    CompleteBatch::new(
        &shape,
        [7; 16],
        version(sequence),
        vec![Mutation::Delete {
            keyspace,
            key: key.to_vec().into(),
        }],
        limits(),
    )
    .expect("valid delete batch")
}

/// [`published_put`] for a delete.
fn published_delete(
    table: &HybridTable,
    shape: &KeyShape,
    sequence: u64,
    key: [u8; 4],
    partition: u32,
    offset: u64,
) {
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let position = VersionPosition::member(
        version(sequence),
        partition,
        PhysicalValueAddress {
            partition,
            segment_generation: 1,
            offset,
            len: 64,
        },
        0,
        RecordDescriptor {
            operation_index: 0,
            offset: 8,
            len: 24,
            keyspace: 0,
            kind: RecordKind::Delete,
            key_len: 4,
            value_offset: 14,
            value_len: 0,
        },
    )
    .expect("valid published position");
    table
        .insert_published(
            &[PublishedMutation {
                keyspace,
                key: &key,
                kind: RecordKind::Delete,
                position,
                value: None,
            }],
            64,
        )
        .expect("publish");
}

/// One put of `key` at `sequence` published into `table`, whose value frame is
/// at `offset` of stream `partition`.
fn published_put(
    table: &HybridTable,
    shape: &KeyShape,
    sequence: u64,
    key: [u8; 4],
    partition: u32,
    offset: u64,
) {
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let position = VersionPosition::member(
        version(sequence),
        partition,
        PhysicalValueAddress {
            partition,
            segment_generation: 1,
            offset,
            len: 64,
        },
        0,
        RecordDescriptor {
            operation_index: 0,
            offset: 8,
            len: 24,
            keyspace: 0,
            kind: RecordKind::Put,
            key_len: 4,
            value_offset: 14,
            value_len: 2,
        },
    )
    .expect("valid published position");
    table
        .insert_published(
            &[PublishedMutation {
                keyspace,
                key: &key,
                kind: RecordKind::Put,
                position,
                value: Some(&Bytes::from_static(b"value")),
            }],
            64,
        )
        .expect("publish");
}

/// The disk a crash leaves right after a forced store at cut 3: every put in
/// `puts` (`sequence`, key, stream, offset) is below the cut and in a blob, and
/// the process is gone. Returns the directory and the cuts a reopen shares.
fn disk_after_a_store_at_cut_3(
    puts: &[(u64, [u8; 4], u32, u64)],
) -> (tempdir::TempDir, CutSources) {
    let shape = Arc::new(shape());
    let dir = tempdir::TempDir::new("hybrid-replay-below-cut").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = HybridTable::open(
        dir.path(),
        shape.clone(),
        &HybridIndexConfig::default(),
        cuts.clone(),
        crate::metrics::Metrics::new(),
        &[0, 1],
    )
    .expect("open table");
    for &(sequence, key, partition, offset) in puts {
        published_put(&table, &shape, sequence, key, partition, offset);
    }
    cuts.set_applied(version(3));
    cuts.set_published(version(3));
    let stored = table.snapshot_for_relocation(version(3)).expect("store");
    assert!(stored.stored, "{stored:?}");
    assert_eq!(stored.cut, version(3));
    drop(table);
    (dir, cuts)
}

fn reopen(dir: &tempdir::TempDir, cuts: &CutSources) -> HybridTable {
    HybridTable::open(
        dir.path(),
        Arc::new(shape()),
        &HybridIndexConfig::default(),
        cuts.clone(),
        crate::metrics::Metrics::new(),
        &[0, 1],
    )
    .expect("reopen table")
}

/// Two writes of one key, on two owners, applied newer first or older first,
/// then a crash. The newer is a put or a delete. Recovery reads the owner logs
/// in version order: the newer wins whichever owner holds it and whatever the
/// stored cut covered, except when a lost frame ends the durable prefix below it.
#[test]
fn replay_orders_same_key_writes_of_two_owners_by_version() {
    #[derive(Clone, Copy, Debug)]
    enum Crash {
        /// Both applied; the store's cut (3) lies between them, so the older is
        /// in the blob and the newer only in memory.
        CutBetween,
        /// The older is still held at the store (cut 2), the newer applied.
        OlderHeld,
        /// The older's frame never became durable, so neither write survives:
        /// recovery stops below it.
        OlderLost,
        /// Only the newer's frame is lost: the older survives.
        NewerLost,
    }
    for (older_stream, newer_is_delete) in [(0u32, false), (0, true), (1, false), (1, true)] {
        for crash in [
            Crash::CutBetween,
            Crash::OlderHeld,
            Crash::OlderLost,
            Crash::NewerLost,
        ] {
            let case = format!(
                "older on stream {older_stream}, newer is delete {newer_is_delete}, {crash:?}"
            );
            let newer_stream = 1 - older_stream;
            let shape = Arc::new(shape());
            let dir = tempdir::TempDir::new("hybrid-replay-same-key").expect("scratch directory");
            let cuts = CutSources::new(1);
            let table = HybridTable::open(
                dir.path(),
                shape.clone(),
                &HybridIndexConfig::default(),
                cuts.clone(),
                crate::metrics::Metrics::new(),
                &[0, 1],
            )
            .expect("open table");
            let advance = |applied: u64| {
                cuts.set_published(version(applied));
                cuts.set_applied(version(applied));
            };
            published_put(&table, &shape, 1, KEY, 0, 0);
            advance(2);
            if newer_is_delete {
                published_delete(&table, &shape, 3, KEY, newer_stream, 256);
            } else {
                published_put(&table, &shape, 3, KEY, newer_stream, 256);
            }
            // The applied prefix holds the stored cut; everything at or above it
            // that is not covered by the blobs comes from replay.
            let store_cut = match crash {
                Crash::CutBetween | Crash::NewerLost => 3,
                Crash::OlderHeld | Crash::OlderLost => 2,
            };
            if !matches!(crash, Crash::OlderHeld) {
                published_put(&table, &shape, 2, KEY, older_stream, 128);
                advance(store_cut);
            }
            let stored = table
                .snapshot_for_relocation(version(store_cut))
                .expect("store");
            assert!(stored.stored, "{case}: {stored:?}");
            assert_eq!(stored.cut, version(store_cut), "{case}");
            drop(table);
            let table = reopen(&dir, &cuts);

            let frames = |stream: u32| {
                let mut frames = Vec::new();
                if stream == 0 {
                    frames.push((batch(1, &[(KEY, b"base")]), 0));
                }
                if stream == older_stream && !matches!(crash, Crash::OlderLost) {
                    frames.push((batch(2, &[(KEY, b"older")]), 128));
                }
                if stream == newer_stream && !matches!(crash, Crash::NewerLost) {
                    let newer = if newer_is_delete {
                        delete_batch(3, KEY)
                    } else {
                        batch(3, &[(KEY, b"newer")])
                    };
                    frames.push((newer, 256));
                }
                frames
            };
            let pages =
                ScriptedPages::new()
                    .page(0, 1, 0, frames(0), None)
                    .page(1, 1, 0, frames(1), None);
            let fronts = [front(0, 1, 0), front(1, 1, 0)];
            let acknowledged = match crash {
                Crash::OlderLost => 2,
                Crash::NewerLost => 3,
                Crash::CutBetween | Crash::OlderHeld => 4,
            };
            replay_pages(
                &table,
                pages,
                below(acknowledged),
                &fronts,
                &live_of(&fronts),
                8,
                64,
            )
            .expect("replay");

            let expected = match crash {
                Crash::CutBetween | Crash::OlderHeld => {
                    (!newer_is_delete).then_some((version(3), newer_stream))
                }
                Crash::OlderLost => Some((version(1), 0)),
                Crash::NewerLost => Some((version(2), older_stream)),
            };
            let found =
                indexed(&table, KEY).map(|position| (position.batch(), position.location_id()));
            assert_eq!(found, expected, "{case}");
        }
    }
}

#[test]
fn a_stream_floor_below_the_cut_cannot_hide_a_newer_blob_entry() {
    // The shape of the seed-49185 loss. K is written at v1 on stream 0 and
    // overwritten at v2 on stream 1; both are below the stored cut 3, so the
    // blob holds K at v2. Stream 0's stored front is floored to offset 0 and
    // re-reads v1; stream 1's front (128) is above v2, so v2 is not re-read.
    // Applied, the re-read v1 would replace the cell overlay and hide the
    // blob's v2 (a read finds the overlay first).
    let (dir, cuts) = disk_after_a_store_at_cut_3(&[(1, KEY, 0, 0), (2, KEY, 1, 0)]);
    let table = reopen(&dir, &cuts);
    assert_eq!(table.opened_cut(), version(3));
    let other = [9, 0, 0, 0];
    let pages = ScriptedPages::new()
        .page(0, 1, 0, vec![(batch(1, &[(KEY, b"old")]), 0)], None)
        .page(1, 1, 128, vec![(batch(4, &[(other, b"tail")]), 128)], None);
    let fronts = [front(0, 1, 0), front(1, 1, 128)];
    let report =
        replay_pages(&table, pages, |_| true, &fronts, &live_of(&fronts), 8, 64).expect("replay");

    // The read first: this is the lost-key symptom, an older entry hiding the
    // blob's newer one.
    let position = indexed(&table, KEY).expect("K is indexed");
    assert_eq!(
        (position.batch(), position.location_id()),
        (version(2), 1),
        "the blob's newer entry must win over the re-read older batch"
    );
    let tail = indexed(&table, other).expect("the tail batch is applied");
    assert_eq!(tail.batch(), version(4));
    assert_eq!(report.below_cut_skipped, 1, "v1 is read and not applied");
    assert_eq!(report.tail_batches, 1, "only v4 is the tail");
}

#[test]
fn an_entry_re_read_at_or_above_the_cut_is_followed_by_its_newer_entry() {
    // Second half of the argument. Every batch at or above the cut is yielded in
    // version order, so a key whose entries straddle the cut ends at its newest
    // one: K is v1 (stream 0, below the cut, re-read and dropped), v2 (stream
    // 1, below the cut, in the blob) and v4 (stream 1, above the cut, replayed).
    // Z has only the dropped v1 and must come from the blob.
    let z = [2, 0, 0, 0];
    let (dir, cuts) = disk_after_a_store_at_cut_3(&[(1, KEY, 0, 0), (1, z, 0, 0), (2, KEY, 1, 0)]);
    let table = reopen(&dir, &cuts);
    let pages = ScriptedPages::new()
        .page(
            0,
            1,
            0,
            vec![(batch(1, &[(KEY, b"old"), (z, b"z")]), 0)],
            None,
        )
        .page(1, 1, 128, vec![(batch(4, &[(KEY, b"newest")]), 128)], None);
    let fronts = [front(0, 1, 0), front(1, 1, 128)];
    let report =
        replay_pages(&table, pages, |_| true, &fronts, &live_of(&fronts), 8, 64).expect("replay");
    assert_eq!(report.below_cut_skipped, 1);
    assert_eq!(report.tail_batches, 1);

    let newest = indexed(&table, KEY).expect("K is indexed");
    assert_eq!((newest.batch(), newest.location_id()), (version(4), 1));
    let from_blob = indexed(&table, z).expect("Z is in the blob");
    assert_eq!(
        (from_blob.batch(), from_blob.location_id()),
        (version(1), 0)
    );
}

#[test]
fn the_batch_at_the_cut_is_not_in_the_blobs_and_recovery_applies_it() {
    // Paper 3.4: recovery replays the WAL from `replay-from`. A version cut is
    // exclusive (A13: cuts are exclusive, starts inclusive), so a cell holds
    // every batch BELOW the cut and none at or above it. The batch at exactly
    // the cut is the first batch written after the checkpoint, so no blob holds
    // it and recovery must apply it.
    //
    // A `version <= region_cut` filter would skip this batch and lose its keys:
    // the region's version cut is exclusive, while a stream's `replay_from` is
    // an inclusive BYTE start (region.rs `StreamFront`). The two bounds must not
    // be exchanged. This test is RED under that mutant.
    let at_cut = [7, 0, 0, 0];
    let (dir, cuts) = disk_after_a_store_at_cut_3(&[(1, KEY, 0, 0)]);
    let table = reopen(&dir, &cuts);
    assert_eq!(table.opened_cut(), version(3));
    let pages = ScriptedPages::new().page(
        0,
        1,
        128,
        vec![(batch(3, &[(at_cut, b"at-cut")]), 128)],
        None,
    );
    let fronts = [front(0, 1, 128)];
    let report =
        replay_pages(&table, pages, |_| true, &fronts, &live_of(&fronts), 8, 64).expect("replay");
    assert_eq!(report.tail_batches, 1, "the batch at the cut is the tail");
    assert_eq!(
        report.below_cut_skipped, 0,
        "a batch at the cut is not below it"
    );
    let position = indexed(&table, at_cut).expect("the batch at the cut is applied");
    assert_eq!(
        position.batch(),
        version(3),
        "the at-cut batch is applied at its own version"
    );
}

#[test]
fn the_cut_comes_from_the_region_loaded_at_open_not_from_a_later_store() {
    let (dir, cuts) = disk_after_a_store_at_cut_3(&[(1, KEY, 0, 0), (2, KEY, 1, 0)]);
    let table = reopen(&dir, &cuts);
    assert_eq!(table.opened_cut(), version(3));
    // A later store moves the stored cut; the cut recovery replays from stays.
    published_put(&table, &shape(), 3, [5, 0, 0, 0], 1, 128);
    cuts.set_applied(version(5));
    cuts.set_published(version(5));
    let later = table
        .snapshot_for_relocation(version(5))
        .expect("later store");
    assert!(later.stored && later.cut > version(3), "{later:?}");
    assert_eq!(table.stored_cut(), later.cut);
    assert_eq!(table.opened_cut(), version(3));
}

#[test]
fn a_range_clear_below_the_cut_is_skipped_and_resurrects_no_key() {
    // K is put at v1 on stream 0 and the whole cell range is cleared at v2 on
    // stream 1; both are below the stored cut 3, so the region holds the cell
    // empty. Stream 0's floor re-reads the put (v1); stream 1's front is past
    // the clear, so the clear is not re-read. Applied, the put would bring K
    // back. Skipped, the cell stays empty, which the region already says.
    let shape = Arc::new(shape());
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let dir = tempdir::TempDir::new("hybrid-replay-drop-below-cut").expect("scratch directory");
    let cuts = CutSources::new(1);
    {
        let table = HybridTable::open(
            dir.path(),
            shape.clone(),
            &HybridIndexConfig::default(),
            cuts.clone(),
            crate::metrics::Metrics::new(),
            &[0, 1],
        )
        .expect("open table");
        published_put(&table, &shape, 1, KEY, 0, 0);
        table
            .drop_cells(keyspace, CellId::Integer(0), CellId::Integer(0), version(2))
            .expect("range clear");
        cuts.set_applied(version(3));
        cuts.set_published(version(3));
        let stored = table.snapshot_for_relocation(version(3)).expect("store");
        assert!(stored.stored && stored.cut == version(3), "{stored:?}");
        assert!(indexed(&table, KEY).is_none(), "the clear is live");
    }
    let table = reopen(&dir, &cuts);
    assert_eq!(table.opened_cut(), version(3));
    assert!(
        indexed(&table, KEY).is_none(),
        "the region holds the cell empty"
    );
    let pages = ScriptedPages::new()
        .page(0, 1, 0, vec![(batch(1, &[(KEY, b"old")]), 0)], None)
        .page(1, 1, 128, vec![], None);
    let fronts = [front(0, 1, 0), front(1, 1, 128)];
    let report =
        replay_pages(&table, pages, |_| true, &fronts, &live_of(&fronts), 8, 64).expect("replay");
    assert!(
        indexed(&table, KEY).is_none(),
        "a put below the cut must not bring back a key the stored clear removed"
    );
    assert_eq!(report.below_cut_skipped, 1);
    assert_eq!(report.tail_batches, 0);
}
