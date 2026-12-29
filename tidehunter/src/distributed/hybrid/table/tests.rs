//! Table-level behaviour that needs no owner: the index half of put → get →
//! reopen, cut visibility, tombstones, the monotone stored target and the
//! relocation clamp. Owner drain and value reads are covered where an owner
//! exists (the leased fixture tests); the native value cache is covered by
//! [`value_cache`].

use super::{HybridTable, PublishedMutation, RelocationApply, ResolvedValue};
use crate::db::WalEntry;
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress, RecordDescriptor};
use crate::index::index_format::{HEADER_SIZE, IndexFormat};
use crate::index::index_table::IndexTable;
use crate::key_shape::{KeyShape, KeyShapeBuilder, KeySpace, KeyType};
use crate::large_table::Loader;
use crate::metrics::Metrics;
use crate::wal::PreparedWalWrite;
use crate::wal::position::IndexPosition;
use minibytes::Bytes;
use parking_lot::Mutex;
use std::sync::Arc;

mod access;
mod anchor;
mod boundary;
mod checkpoint_pin;
mod health_waits;
mod index_blob_cache;
mod index_blobs;
mod layout;
mod parallel_insert;
mod parallel_insert_anchor;
mod parallel_insert_drop;
mod parallel_insert_promotion;
mod pending_promotion;
mod repoint_flush;
mod resident;
mod same_key_order;
mod shard_preload;
mod value_cache;

fn shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, 1, KeyType::uniform(1)))
}

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 1, sequence }
}

/// Offset of the fixture member inside its batch (the descriptor's `offset`).
const DESCRIPTOR_OFFSET: u32 = 8;

/// Where `VersionPosition::member` puts the member frame of a batch at
/// `batch_offset`: the address a read fetches, not the batch address. The
/// literal layout is pinned by `the_fixture_member_address_is_the_member_frame`
/// and `position/tests.rs`.
fn member_offset(batch_offset: u64) -> u64 {
    batch_offset + u64::from(DESCRIPTOR_OFFSET)
}

fn position(sequence: u64, offset: u64) -> VersionPosition {
    VersionPosition::member(
        version(sequence),
        0,
        PhysicalValueAddress {
            partition: 0,
            segment_generation: 1,
            offset,
            len: 64,
        },
        0,
        RecordDescriptor {
            operation_index: 0,
            offset: DESCRIPTOR_OFFSET,
            len: 24,
            keyspace: 0,
            kind: RecordKind::Put,
            key_len: 4,
            value_offset: 14,
            value_len: 2,
        },
    )
    .expect("valid test position")
}

struct Fixture {
    dir: tempdir::TempDir,
    table: HybridTable,
    cuts: CutSources,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::with_config(name, HybridIndexConfig::default())
    }

    fn with_config(name: &str, config: HybridIndexConfig) -> Self {
        let dir = tempdir::TempDir::new(name).expect("scratch directory");
        let cuts = CutSources::new(1);
        let table = HybridTable::open(
            dir.path(),
            shape(),
            &config,
            cuts.clone(),
            Metrics::new(),
            &[0, 1],
        )
        .expect("open table");
        Self { dir, table, cuts }
    }

    fn reopen(&mut self) {
        self.cuts = CutSources::new(2);
        self.table = open(&self.dir, &self.cuts);
    }

    fn ks(&self) -> KeySpace {
        self.table
            .shape()
            .iter_ks()
            .next()
            .expect("one keyspace")
            .id()
    }

    fn publish(&self, kind: RecordKind, key: u8, sequence: u64, offset: u64) {
        self.table
            .insert_published(
                &[PublishedMutation {
                    keyspace: self.ks(),
                    key: &[key; 4],
                    kind,
                    position: position(sequence, offset),
                    value: (kind == RecordKind::Put)
                        .then_some(&Bytes::from_static(b"fixture value")),
                }],
                64,
            )
            .expect("publish");
    }

    fn get(&self, key: u8, cut: BatchVersion) -> Option<VersionPosition> {
        self.table.get(self.ks(), &[key; 4], cut).expect("lookup")
    }
}

fn open(dir: &tempdir::TempDir, cuts: &CutSources) -> HybridTable {
    HybridTable::open(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        cuts.clone(),
        Metrics::new(),
        &[0, 1],
    )
    .expect("open table")
}

// ---- real index WAL: `HybridLoader::load` / `index_reader` ----
//
// Found by the S6t run: `load` once handed the index-WAL frame, with its
// 2-byte `[type][keyspace]` prefix, to the index decoder. Every test below
// writes through the loader's real index WAL writer (`Loader::flush`).

/// A position whose operation index differs per entry, so a loaded row proves
/// the fields survive the encoding.
fn varied(sequence: u64, offset: u64, operation_index: u32) -> VersionPosition {
    VersionPosition::member(
        version(sequence),
        0,
        PhysicalValueAddress {
            partition: 0,
            segment_generation: 1,
            offset,
            len: 64,
        },
        operation_index,
        RecordDescriptor {
            operation_index,
            offset: DESCRIPTOR_OFFSET,
            len: 24,
            keyspace: 0,
            kind: RecordKind::Put,
            key_len: 4,
            value_offset: 14,
            value_len: 2,
        },
    )
    .expect("valid varied position")
}

/// Rows are compared on every field the encoding carries: the position's
/// `PartialEq` is logical only (batch, operation index).
fn assert_rows(table: &IndexTable<VersionPosition>, expected: &[(Bytes, VersionPosition)]) {
    let loaded: Vec<_> = table.iter().collect();
    assert_eq!(loaded.len(), expected.len(), "entry count");
    for ((loaded_key, loaded), (key, expected)) in loaded.iter().zip(expected) {
        assert_eq!(loaded_key, key);
        assert_eq!(loaded.batch(), expected.batch(), "{key:?}");
        assert_eq!(
            loaded.operation_index(),
            expected.operation_index(),
            "{key:?}"
        );
        assert_eq!(loaded.location_id(), expected.location_id(), "{key:?}");
        assert_eq!(loaded.offset(), expected.offset(), "{key:?}");
        assert_eq!(loaded.len(), expected.len(), "{key:?}");
        assert!(loaded.same_physical(expected));
    }
}

#[test]
fn a_published_put_is_visible_only_above_its_version() {
    let fixture = Fixture::new("hybrid-table-visible");
    fixture.publish(RecordKind::Put, 1, 3, 128);
    fixture.table.advance_applied(version(4));
    assert_eq!(
        fixture.get(1, version(4)).map(|found| found.offset()),
        Some(member_offset(128)),
        "a cut above the version sees the put",
    );
    assert!(
        fixture.get(1, version(3)).is_none(),
        "a cut is exclusive: the version itself is not yet below it",
    );
    assert!(
        fixture.get(2, version(4)).is_none(),
        "an absent key has no position"
    );
}

#[test]
fn a_tombstone_hides_the_older_put_from_later_cuts_only() {
    let fixture = Fixture::new("hybrid-table-delete");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Delete, 1, 5, 200);
    fixture.table.advance_applied(version(6));
    assert!(
        fixture.get(1, version(6)).is_none(),
        "deleted at the live cut"
    );
    assert_eq!(
        fixture.get(1, version(4)).map(|found| found.offset()),
        Some(member_offset(100)),
        "a cut below the delete still reads the put",
    );
}

#[test]
fn a_later_write_to_the_same_key_wins_by_version() {
    let fixture = Fixture::new("hybrid-table-overwrite");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Put, 1, 4, 300);
    fixture.table.advance_applied(version(5));
    assert_eq!(
        fixture.get(1, version(5)).map(|found| found.offset()),
        Some(member_offset(300)),
    );
    assert_eq!(
        fixture.get(1, version(3)).map(|found| found.offset()),
        Some(member_offset(100)),
    );
}

/// A relocation update prepared before an overwrite or another re-point must
/// not replace the new head. The last-chunk drop must not remove it either.
#[test]
fn relocation_compare_and_set_preserves_a_newer_head() {
    for overwrite in [false, true] {
        let fixture = Fixture::new("hybrid-relocation-stale");
        let ks = fixture.ks();
        let key = [1; 4];
        let cell = fixture.table.shape().ks(ks).cell_id(&key);
        let reduced =
            Bytes::copy_from_slice(fixture.table.shape().ks(ks).reduce_key(&key).as_ref());
        fixture.publish(RecordKind::Put, 1, 2, 100);
        fixture.table.advance_applied(version(3));
        let old = fixture.get(1, version(3)).expect("original position");
        let first_copy = old
            .moved_to(0, position(2, 200).offset(), position(2, 200).len())
            .expect("valid first copy");
        // Its own address, also apart from the overwrite's at 900: a stale
        // copy at the newer head's address would hide a wrong re-point.
        let stale_copy = old
            .moved_to(0, position(2, 700).offset(), position(2, 700).len())
            .expect("valid stale copy");
        if overwrite {
            fixture.publish(RecordKind::Put, 1, 4, 900);
            fixture.table.advance_applied(version(5));
        } else {
            fixture
                .table
                .relocation_apply(
                    ks,
                    &cell,
                    RelocationApply::Repoint(&[(reduced.clone(), old, first_copy)]),
                    &[(0, 1, 500)],
                )
                .expect("first re-point");
        }
        let current = fixture.get(1, version(6)).expect("new head");
        fixture
            .table
            .relocation_apply(
                ks,
                &cell,
                RelocationApply::Repoint(&[(reduced, old, stale_copy)]),
                &[(0, 1, 500)],
            )
            .expect("stale re-point");
        let after = fixture.get(1, version(6)).expect("head survives");
        assert!(
            after.same_physical(&current),
            "overwrite={overwrite}: {after:?} != {current:?}"
        );
    }
}

#[test]
fn advance_applied_moves_the_applied_and_publication_cuts_together() {
    let fixture = Fixture::new("hybrid-table-applied");
    let start = fixture.table.current();
    fixture.table.advance_applied(version(7));
    assert_eq!(fixture.table.current(), version(7));
    assert_eq!(fixture.table.cuts().applied(), version(7));
    assert!(version(7) > start);
    // Monotone: an older value never lowers either cut.
    fixture.table.advance_applied(version(3));
    assert_eq!(fixture.table.current(), version(7));
}

#[test]
fn the_stored_target_never_moves_back_under_a_held_checkpoint() {
    let fixture = Fixture::new("hybrid-table-target");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(8));
    assert_eq!(fixture.table.stored_target(), version(8));
    let (cut, latch) = fixture.table.pin_checkpoint();
    assert_eq!(cut, version(8), "the pin samples the publication watermark");
    fixture.table.advance_applied(version(10));
    assert_eq!(
        fixture.table.last_processed(),
        version(8),
        "a held latch clamps the flush frontier",
    );
    assert_eq!(
        fixture.table.stored_target(),
        version(8),
        "the target is the clamp while the checkpoint is held",
    );
    drop(latch);
    assert_eq!(fixture.table.stored_target(), version(10));
}

#[test]
fn a_snapshot_stores_once_and_is_a_no_op_when_nothing_moved() {
    let fixture = Fixture::new("hybrid-table-snapshot");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(3));
    let first = fixture.table.snapshot().expect("first snapshot");
    assert!(first.stored && !first.forced);
    // The put's cell is dirty and unflushed: the cadence pass does not flush a
    // byte-fresh cell, so the region names the cell's anchor instead of the
    // head `3`, and recovery replays the put (native `replay_from`,
    // snapshot.rs rule 3). The anchor is `min(first batch, last_processed at
    // the first insert)` (S4e `anchor_cut`): the put was inserted while nothing
    // was applied yet, so it is the epoch start `0`, below the put's batch `2`.
    // A forced pass names the head, see
    // `a_flushed_cell_lets_the_stored_cut_reach_the_head`.
    assert_eq!(first.cut, version(0));
    assert_eq!(first.promotion_cut, first.cut);
    assert_eq!(fixture.table.stored_cut(), version(0));
    let second = fixture.table.snapshot().expect("second snapshot");
    assert!(!second.stored, "an unchanged head stores nothing");
    assert_eq!(second.cut, first.cut);
}

#[test]
fn a_flushed_cell_lets_the_stored_cut_reach_the_head() {
    let fixture = Fixture::new("hybrid-table-flushed-head");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(3));
    let forced = fixture
        .table
        .snapshot_for_relocation(version(3))
        .expect("forced pass flushes the dirty cell");
    assert!(forced.stored);
    assert_eq!(forced.cut, version(3));
    assert_eq!(fixture.table.stored_cut(), version(3));
    let again = fixture.table.snapshot().expect("cadence pass");
    assert!(!again.stored, "the head is already stored");
}

#[test]
fn a_reopen_reads_what_the_stored_region_names() {
    let mut fixture = Fixture::new("hybrid-table-reopen");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(3));
    // A forced pass flushes every dirty cell; the cadence pass would leave this
    // freshly written cell in memory (it is not byte-stale), and with no owner to
    // replay from, only a flushed cell survives a reopen.
    let stored = fixture
        .table
        .snapshot_for_relocation(version(3))
        .expect("forced store");
    assert!(stored.stored);
    fixture.reopen();
    // A new open is a new generation whose fronts start at `{2, 0}`, above every
    // earlier-generation batch (A17), so the stored put is below any cut taken
    // in the new epoch.
    let above = BatchVersion {
        epoch: 2,
        sequence: 1,
    };
    assert_eq!(
        fixture.get(1, above).map(|found| found.offset()),
        Some(member_offset(100)),
    );
    assert_eq!(fixture.table.stored_cut(), version(3));
}

#[test]
fn the_first_snapshot_after_a_reopen_advances_to_the_new_epoch() {
    let mut fixture = Fixture::new("hybrid-table-first-snapshot");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(3));
    fixture.table.snapshot().expect("snapshot");
    fixture.reopen();
    // Zero post-recovery writes: the fronts sit at `{2, 0}`, above the stored
    // head, so one store advances the head and flushes whatever replay applied.
    assert_eq!(
        fixture.table.last_processed(),
        BatchVersion {
            epoch: 2,
            sequence: 0
        }
    );
    let pass = fixture
        .table
        .snapshot()
        .expect("first snapshot after reopen");
    assert!(pass.stored);
    assert_eq!(
        pass.cut,
        BatchVersion {
            epoch: 2,
            sequence: 0
        }
    );
}

/// The flusher's L1 clean-up drops every entry below `Loader::min_position`.
/// A hybrid index entry is never dead by version, so the floor must be NONE:
/// a floor at the serving epoch's first version (the earlier default) deleted
/// every earlier-epoch entry after a reopen.
#[test]
fn a_reopened_epoch_keeps_earlier_epoch_entries_through_the_l1_clean_up() {
    let mut fixture = Fixture::new("hybrid-table-min-position");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.reopen();
    let floor = Loader::min_position(&*fixture.table);
    let earlier_epoch = position(2, 100);
    assert!(!earlier_epoch.below(floor), "{floor:?} drops live entries");

    // Exactly what the flusher runs over an L1 blob.
    let mut blob = IndexTable::<VersionPosition>::default();
    blob.insert(vec![1u8; 4].into(), earlier_epoch);
    blob.retain_above_position(floor, false);
    assert_eq!(blob.len(), 1, "the clean-up dropped an earlier-epoch entry");

    // Negative control: a floor at the new epoch's first version is above
    // every earlier-epoch position and empties the blob.
    let old_default = BatchVersion {
        epoch: 2,
        sequence: 0,
    };
    assert!(earlier_epoch.below(old_default));
    blob.retain_above_position(old_default, false);
    assert_eq!(blob.len(), 0);
}

/// Layout pin for the fixture: the stored address is the member frame, i.e. the
/// batch offset plus the descriptor offset, never the batch address (EFFECTIVE
/// §1).
#[test]
fn the_fixture_member_address_is_the_member_frame() {
    let member = position(3, 128);
    assert_eq!(member.offset(), 136, "128 + 8 (descriptor)");
    assert_eq!(
        member.len(),
        24,
        "the descriptor length, not the batch's 64"
    );
    assert_eq!(member.location_id(), 0, "partition 0 is location 0");
}

#[test]
fn a_region_naming_an_unconfigured_partition_is_refused() {
    let dir = tempdir::TempDir::new("hybrid-table-partitions").expect("scratch directory");
    let cuts = CutSources::new(1);
    let first = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        cuts.clone(),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("open table");
    // A first open has stored nothing, so any configuration is acceptable.
    first
        .validate_partitions(&[0, 1])
        .expect("no stored fronts");
    assert!(first.opened_fronts().is_empty());
    first.advance_applied(version(2));
    first.snapshot().expect("snapshot stores the two streams");
    drop(first);
    let reopened = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(2),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("reopen table");
    assert_eq!(reopened.opened_fronts().len(), 2);
    reopened
        .validate_partitions(&[0, 1])
        .expect("the stored partitions are configured");
    let error = reopened
        .validate_partitions(&[1])
        .expect_err("partition 0 is no longer configured");
    assert!(error.to_string().contains("partition 0"), "{error}");
}

#[test]
fn the_stream_fronts_follow_the_partitions_the_table_was_opened_with() {
    let dir = tempdir::TempDir::new("hybrid-table-streams").expect("scratch directory");
    let table = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(1),
        Metrics::new(),
        &[7, 3],
        &[],
    )
    .expect("open table");
    let fronts = table.stream_fronts();
    assert_eq!(
        fronts
            .iter()
            .map(|front| front.partition)
            .collect::<Vec<_>>(),
        vec![7, 3],
        "the dense stream order is the configured partition order",
    );
    // Nothing allocated: each stream reports its (zero) tail, never a stale front.
    assert!(fronts.iter().all(|front| front.replay_from == 0));
}

/// Invariant I(cell): `cell.last_processed <= min version of the cell's
/// uncovered overlay entries`. Publication inserts in durable-arrival order, so
/// v300 can reach the cell before v200 (`publish_work` inserts a durable slot as
/// soon as it is durable). A dirty cell anchored at the
/// FIRST insert (300) would let a snapshot at head > 300 name replay_from 300
/// while v200 is only in the overlay, and a crash would lose it. The anchor is
/// the minimum version inserted, so the region cut stays at or below 200.
/// Negative control: anchor at `v.frontier()` (the S1S2 default) and the cut is
/// above 200.
#[test]
fn a_lower_version_inserted_after_the_first_keeps_the_cell_anchored_at_it() {
    let fixture = Fixture::new("hybrid-table-anchor");
    fixture.publish(RecordKind::Put, 1, 300, 1000);
    fixture.publish(RecordKind::Put, 2, 200, 2000);
    fixture.table.advance_applied(version(301));
    let stored = fixture.table.snapshot().expect("cadence snapshot");
    assert!(
        stored.cut <= version(200),
        "replay must restart at or below the lower version: {stored:?}"
    );
}

/// The same scenario with a flush requested at a LOW cut through a latch (the
/// S4d interaction): the cell frontier stays at the anchor bound, so after the
/// latch drops the next snapshot still names a cut at or below v200.
#[test]
fn a_flush_at_a_low_cut_keeps_the_anchor_below_the_lower_version() {
    let fixture = Fixture::new("hybrid-table-anchor-latch");
    fixture.publish(RecordKind::Put, 1, 300, 1000);
    fixture.table.advance_applied(version(150));
    let latch = fixture.table.pin_cut(version(150));
    // The forced pass at the clamp flushes the dirty cell at 150.
    fixture
        .table
        .snapshot_for_relocation(version(150))
        .expect("flush at the low cut");
    fixture.publish(RecordKind::Put, 2, 200, 2000);
    fixture.table.advance_applied(version(301));
    drop(latch);
    let stored = fixture.table.snapshot().expect("cadence snapshot");
    assert!(
        stored.cut <= version(200),
        "the low flush must not raise the cell above the lower version: {stored:?}"
    );
}

/// The crash half of the anchor scenario. v300 reaches the empty cell first,
/// v200 second (durable-arrival order across owners), `applied` advances only
/// after both inserts, a cadence snapshot stores, the process dies and a new one
/// opens the region. Replay restarts at the stored cut (inclusive), so the
/// cut must be at or below v200, and the replayed batches then rebuild both
/// versions, v200 included.
///
/// Negative control (mutation run): the S1S2 default anchor
/// (`first.frontier()` with no `anchor_cut` override) stores a cut above v200
/// and the first assertion fails.
#[test]
fn an_out_of_order_cell_reopens_with_a_cut_that_replays_the_lower_version() {
    let mut fixture = Fixture::new("hybrid-table-anchor-reopen");
    fixture.publish(RecordKind::Put, 1, 300, 1000);
    fixture.publish(RecordKind::Put, 2, 200, 2000);
    // Both inserts are in; only now may the publication prefix cover them.
    fixture.table.advance_applied(version(301));
    let stored = fixture.table.snapshot().expect("cadence snapshot");
    assert!(stored.stored);
    assert!(
        stored.cut <= version(200),
        "replay must restart at or below the lower version: {stored:?}"
    );
    fixture.reopen();
    let reopened = fixture.table.stored_cut();
    assert!(reopened <= version(200), "{reopened:?}");
    // Replay from the stored cut inserts what the owners hold at or above it,
    // in version order, and the lower version is back.
    // Only the batches at or above the stored cut are replayed (inclusive), so a
    // cut above v200 would lose it and the `get` below would fail.
    for (key, sequence, offset) in [(2u8, 200u64, 2000u64), (1, 300, 1000)] {
        if version(sequence) >= reopened {
            fixture.publish(RecordKind::Put, key, sequence, offset);
        }
    }
    fixture.table.advance_applied(version(301));
    assert_eq!(
        fixture.get(2, version(301)).map(|found| found.offset()),
        Some(member_offset(2000)),
        "v200 survives the crash"
    );
    assert_eq!(
        fixture.get(1, version(301)).map(|found| found.offset()),
        Some(member_offset(1000))
    );
}

/// `relocation_view` shows every entry at or above `q`: an entry newer than `q`
/// that an earlier flush already promoted (here v4 over v2 of one key, flushed
/// before the latch at q = 3) is what the pass sees. The pass re-points it only
/// by the compare-and-set against the physical entry it read: a stale
/// expectation (the v2 position the view no longer holds) is skipped, the
/// matching one is applied, and a newer overwrite that lands afterwards is left
/// alone.
///
/// Negative control (mutation run): drop the `below_target` test in
/// `relocation_apply` and the re-point outside the target spans is applied
/// ("an entry outside the target spans is not re-pointed"). Comparing by logical
/// identity (`batch ==` instead of `same_physical`) is not caught here, because
/// every stale expectation below differs in its batch; that control is
/// `relocation_compare_and_set_preserves_a_newer_head`.
#[test]
fn a_relocation_view_shows_a_flat_entry_above_q_and_apply_repoints_only_what_it_read() {
    let fixture = Fixture::new("hybrid-table-flat-above-q");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Put, 1, 4, 200);
    fixture.table.advance_applied(version(5));
    fixture
        .table
        .snapshot_for_relocation(version(5))
        .expect("the forced pass flushes both versions");
    let ks = fixture.ks();
    let cell = fixture.table.shape().ks(ks).cell_id(&[1; 4]);
    let view = fixture
        .table
        .relocation_view(ks, &cell, version(3))
        .expect("view at q = 3");
    let (key, seen) = view
        .iter()
        .find(|(_, found)| found.batch() == version(4))
        .unwrap_or_else(|| {
            panic!(
                "the flushed entry at q + 1 is in the view: state {}, view {:?}",
                fixture
                    .table
                    .large_table()
                    .entry_state_for_test(fixture.table.contexts().ks_context(ks), &cell),
                view.iter().collect::<Vec<_>>()
            )
        });
    assert_eq!(seen.offset(), member_offset(200));
    let targets = [(0u32, 1u64, 10_000u64)];

    fixture
        .table
        .relocation_apply(
            ks,
            &cell,
            RelocationApply::Repoint(&[(key.clone(), position(2, 100), position(2, 800))]),
            &targets,
        )
        .expect("stale expectation");
    assert_eq!(
        fixture.get(1, version(5)).map(|found| found.offset()),
        Some(member_offset(200)),
        "an expectation the index no longer holds is skipped"
    );

    let outside = [(0u32, 9u64, 10_000u64)];
    fixture
        .table
        .relocation_apply(
            ks,
            &cell,
            RelocationApply::Repoint(&[(key.clone(), seen, position(4, 600))]),
            &outside,
        )
        .expect("target span of another stream");
    assert_eq!(
        fixture.get(1, version(5)).map(|found| found.offset()),
        Some(member_offset(200)),
        "an entry outside the target spans is not re-pointed"
    );

    let moved = position(4, 900);
    fixture
        .table
        .relocation_apply(
            ks,
            &cell,
            RelocationApply::Repoint(&[(key.clone(), seen, moved)]),
            &targets,
        )
        .expect("matching expectation");
    assert_eq!(
        fixture.get(1, version(5)).map(|found| found.offset()),
        Some(member_offset(900)),
        "the entry the pass read is re-pointed"
    );

    fixture.publish(RecordKind::Put, 1, 6, 300);
    fixture.table.advance_applied(version(7));
    fixture
        .table
        .relocation_apply(
            ks,
            &cell,
            RelocationApply::Repoint(&[(key, moved, position(4, 950))]),
            &targets,
        )
        .expect("overwritten expectation");
    assert_eq!(
        fixture.get(1, version(7)).map(|found| found.offset()),
        Some(member_offset(300)),
        "a newer overwrite is never replaced by a re-point of its predecessor"
    );
}

// ---- V5 location-table crash recovery and lookup equivalence ----

#[test]
fn a_crash_before_the_first_region_store_does_not_reuse_a_stored_location_id() {
    let dir = tempdir::TempDir::new("hybrid-location-crash-first").expect("scratch directory");
    let first = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(1),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("open table");
    // The serving generation's location IDs are allocated in memory, but the
    // region is never stored: a crash here leaves no region on disk.
    assert_eq!(first.locations().location_id(0, 1), Some(0));
    assert_eq!(first.locations().location_id(1, 1), Some(1));
    drop(first);
    assert!(
        !dir.path().join(crate::db::CONTROL_REGION_FILE).exists(),
        "no region was stored before the crash"
    );
    let reopened = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(2),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("reopen table");
    assert_eq!(reopened.locations().location_id(0, 2), Some(0));
    assert_eq!(reopened.locations().location_id(1, 2), Some(1));
    assert_eq!(
        reopened.locations().location_id(0, 1),
        None,
        "the crashed serving generation was never persisted"
    );
}

#[test]
fn a_crash_between_the_location_append_and_the_region_store_keeps_the_stored_table() {
    let dir = tempdir::TempDir::new("hybrid-location-crash-append").expect("scratch directory");
    let first = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(1),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("open table");
    first.advance_applied(version(2));
    first.snapshot().expect("store the first region");
    assert_eq!(first.locations().location_id(0, 1), Some(0));
    assert_eq!(first.locations().location_id(1, 1), Some(1));
    drop(first);

    // Reopen at epoch 2: the location table appends the new serving
    // generation in memory, then the process crashes before the region store.
    let second = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(2),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("reopen table");
    assert_eq!(second.locations().location_id(0, 2), Some(2));
    assert_eq!(second.locations().location_id(1, 2), Some(3));
    drop(second);

    // The stored region still names only the first generation's rows; the
    // next open appends the new serving generation after them.
    let third = HybridTable::open_with_partitions(
        dir.path(),
        shape(),
        &HybridIndexConfig::default(),
        CutSources::new(3),
        Metrics::new(),
        &[0, 1],
        &[],
    )
    .expect("reopen after the crash");
    assert_eq!(third.locations().location_id(0, 1), Some(0));
    assert_eq!(third.locations().location_id(1, 1), Some(1));
    assert_eq!(third.locations().location_id(0, 3), Some(2));
    assert_eq!(third.locations().location_id(1, 3), Some(3));
    assert_eq!(
        third.locations().location_id(0, 2),
        None,
        "the crashed serving generation was never persisted"
    );
}

#[test]
fn v5_lookup_matches_the_logical_reference() {
    let fixture = Fixture::new("hybrid-v5-lookup-equivalence");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Put, 2, 3, 200);
    fixture.publish(RecordKind::Put, 1, 4, 300);
    fixture.publish(RecordKind::Delete, 2, 5, 400);
    fixture.table.advance_applied(version(6));

    let key1 = fixture.get(1, version(6)).expect("key 1 is live");
    assert_eq!(key1.batch(), version(4));
    assert_eq!(key1.offset(), member_offset(300));
    assert!(fixture.get(2, version(6)).is_none(), "key 2 is deleted");

    let key1_old = fixture.get(1, version(3)).expect("key 1 at cut 3");
    assert_eq!(key1_old.batch(), version(2));
    assert_eq!(key1_old.offset(), member_offset(100));
    let key2_old = fixture.get(2, version(4)).expect("key 2 at cut 4");
    assert_eq!(key2_old.batch(), version(3));
    assert_eq!(key2_old.offset(), member_offset(200));
}
