//! Table-level crash cuts for the snapshot pass.
//!
//! Each test is one durable boundary of `rebuild_control_region`: the pass
//! performs every step up to the boundary and none after, which is exactly what
//! a process crash there leaves behind. The property under test is always the
//! same — the region on disk still names a cut the index can serve, and a
//! reopen replays from the stored per-stream fronts to the same logical state.
//!
//! Uses the coordinator's own local index WAL and control region; no owner is
//! involved, because the durable-cut record is what proves the value bytes
//! (native's value-WAL fsync has no counterpart on the hybrid side).

use super::hooks::{SnapshotBoundary, inject_snapshot_fault};
use super::{rebuild_control_region, snapshot_pass_due, stored_serving_replay_from};
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::region::{HybridRegionStore, snapshot_due};
use crate::distributed::hybrid::table::{HybridTable, PublishedMutation};
use crate::distributed::types::{BatchVersion, PhysicalValueAddress, RecordKind};
use crate::index::position::IndexCut;
use crate::key_shape::{KeyShape, KeyType};
use crate::metrics::Metrics;
use minibytes::Bytes;
use std::sync::Arc;

mod cells;
mod crash;
mod forced;
mod sync_trace;

/// Every test below covers an index-only table (`HybridTable::snapshot` does the
/// same): it has no retained older generation, so its older-row slice is empty
/// and each call passes `&[]` for the generation's rows. Tests that store real
/// older rows are `hybrid/region.rs` and `remote_db/dead_wal_files/tests.rs`,
/// where the rows come from the manifest.
/// One cell: every key of the tests below lands in it, so "a dirty cell" is
/// unambiguous. Tests that need two cells use [`Fixture::with_shape`] and
/// [`two_cell_shape`] and assert through the table's routing that their keys
/// really fall into different cells.
fn shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, 1, KeyType::uniform(1)))
}

/// Two cells (two mutexes of one cell each).
fn two_cell_shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, 2, KeyType::uniform(1)))
}

/// The member descriptor offset `put_key` gives every put.
const DESCRIPTOR_OFFSET: u32 = 8;

/// `VersionPosition::member` names the member, not the batch: the batch offset
/// plus the member descriptor offset.
/// Derived from the same constants the production constructor uses, so the
/// test follows a header change instead of pinning a literal. The tests below
/// pass batch offsets and compare member offsets.
const MEMBER_FRAME_SHIFT: u64 = DESCRIPTOR_OFFSET as u64;

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 1, sequence }
}

struct Fixture {
    dir: tempdir::TempDir,
    table: Arc<HybridTable>,
    cuts: CutSources,
    config: HybridIndexConfig,
    shape: Arc<KeyShape>,
}

impl Fixture {
    /// Sui's production index values: the stale-unload window is 7.5 GiB, so a
    /// freshly dirtied cell is never stale and the cadence pass leaves it alone.
    fn new(name: &str) -> Self {
        Self::with_config(name, HybridIndexConfig::for_tests())
    }

    /// A zero stale-unload window: every dirty cell is stale, so the ordinary
    /// (non-forced) cadence pass flushes everything and its cut advances. This
    /// is how the cadence path — the one Sui runs every 8 GiB — is exercised
    /// deterministically, without the forced path's flush-everything threshold.
    fn eager(name: &str) -> Self {
        Self::with_config(
            name,
            HybridIndexConfig {
                snapshot_unload_threshold: 0,
                ..HybridIndexConfig::for_tests()
            },
        )
    }

    fn with_config(name: &str, config: HybridIndexConfig) -> Self {
        Self::with_shape(name, config, shape())
    }

    fn with_shape(name: &str, config: HybridIndexConfig, shape: Arc<KeyShape>) -> Self {
        let dir = tempdir::TempDir::new(name).expect("scratch directory");
        let cuts = CutSources::new(1);
        let table = Arc::new(
            HybridTable::open(
                dir.path(),
                shape.clone(),
                &config,
                cuts.clone(),
                Metrics::new(),
                &[0, 1],
            )
            .expect("open table"),
        );
        Self {
            dir,
            table,
            cuts,
            config,
            shape,
        }
    }

    fn reopen(&mut self) {
        self.table = Arc::new(
            HybridTable::open(
                self.dir.path(),
                self.shape.clone(),
                &self.config,
                self.cuts.clone(),
                Metrics::new(),
                &[0, 1],
            )
            .expect("reopen table"),
        );
    }

    /// The cell the table's own routing gives `key_seed`'s key. Tests that need
    /// "different cells" assert it through this, not through key parity.
    fn cell_of(&self, key_seed: u8) -> crate::cell::CellId {
        self.shape
            .iter_ks()
            .next()
            .expect("one keyspace")
            .cell_id(&[key_seed; 4])
    }

    /// One published put at `sequence`, so the pass has a dirty cell whose
    /// frontier the stored region must name.
    fn put(&self, sequence: u64) {
        self.put_key(sequence, sequence as u8, 128);
    }

    /// A published put of key `key_seed` at `sequence`, backed by a member frame
    /// at `offset`. Two puts with the same sequence are two entries of one
    /// version in the same cell, which is how a dirty cell below the stored head
    /// is produced for the forced-store test.
    fn put_key(&self, sequence: u64, key_seed: u8, offset: u64) {
        let keyspace = self.shape.iter_ks().next().expect("one keyspace").id();
        let position = VersionPosition::member(
            version(sequence),
            0,
            PhysicalValueAddress {
                partition: 0,
                segment_generation: 1,
                offset,
                len: 64,
            },
            0,
            crate::distributed::types::RecordDescriptor {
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
        .expect("valid snapshot position");
        let key = [key_seed; 4];
        self.table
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

    fn advance(&self, sequence: u64) {
        self.cuts.set_applied(version(sequence));
        self.cuts.set_published(version(sequence));
    }

    /// The index position of `key_seed` at the stored head.
    ///
    /// A cut is exclusive, so the query uses one sequence above the stored head;
    /// asking at the head itself would hide the head's own positions. This
    /// fixture has no owners, so a value read is impossible; the index half —
    /// the position the region and the replayed suffix must agree on — is what a
    /// crash cut is allowed to disturb.
    fn indexed_key(&self, key_seed: u8) -> Option<VersionPosition> {
        let keyspace = self.shape.iter_ks().next().expect("one keyspace").id();
        let head = self.table.stored_cut();
        let cut = BatchVersion {
            epoch: head.epoch,
            sequence: head.sequence.saturating_add(1),
        };
        let key = [key_seed; 4];
        self.table.get(keyspace, &key, cut).expect("index lookup")
    }

    fn indexed(&self, sequence: u64) -> Option<VersionPosition> {
        self.indexed_key(sequence as u8)
    }
}

/// Every put in these tests is published one version below the cut the pass
/// advances to (`put(s)` then `advance(s + 1)`): a position equal to the cut is
/// not below it, so it stays in the overlay and a reopen without owners cannot
/// recover it. The ordinary cadence path runs on [`Fixture::eager`] (a zero
/// stale-unload window, so its pass flushes and advances); the forced path
/// flushes every dirty cell whatever the window.
#[test]
fn a_cadence_pass_stores_the_cut_it_covered_and_survives_a_reopen() {
    let mut fixture = Fixture::eager("hybrid-snapshot-cadence");
    fixture.put(5);
    fixture.advance(6);
    let pass =
        rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("cadence pass");
    assert!(pass.stored, "a moved cut must write a region");
    assert!(!pass.forced);
    assert_eq!(pass.cut, version(6));
    assert_eq!(pass.promotion_cut, version(6));
    assert_eq!(fixture.table.stored_cut(), version(6));
    fixture.reopen();
    assert_eq!(fixture.table.stored_cut(), version(6));
    assert!(
        fixture.indexed(5).is_some(),
        "the stored put must be in a blob"
    );
}

#[test]
fn a_drop_cells_clear_defers_the_store_until_its_floor_is_durable() {
    let mut fixture = Fixture::eager("hybrid-snapshot-drop-cells-floor");
    fixture.put(4);
    fixture.advance(5);
    let first = rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true))
        .expect("initial cadence pass");
    assert!(first.stored, "the initial cut must store a region");
    assert_eq!(fixture.table.stored_cut(), version(5));

    let keyspace = fixture.shape.iter_ks().next().expect("one keyspace").id();
    let cell = fixture.cell_of(4);
    fixture.cuts.set_published(version(8));
    fixture.cuts.set_applied(version(8));
    fixture
        .table
        .drop_cells(keyspace, cell.clone(), cell.clone(), version(7))
        .expect("drop cells");
    let deferred = rebuild_control_region(&fixture.table, None, &[], &[], |named| {
        // The gate runs without the region lock, which `stored_cut` takes, and
        // names through the drop floor.
        assert_eq!(fixture.table.stored_cut(), version(5));
        assert_eq!(named, version(8));
        Ok(false)
    })
    .expect("the pass defers instead of failing");
    assert!(
        !deferred.stored,
        "a clear the owners did not sync must not be stored: {deferred:?}"
    );
    assert_eq!(
        fixture.table.stored_cut(),
        version(5),
        "the previous region remains authoritative"
    );
    fixture.reopen();
    assert!(
        fixture.indexed(4).is_some(),
        "the deferred clear must not remove the key from the stored region"
    );

    // Reopen dropped the in-memory clear with the old region; apply the clear
    // again and prove that a store whose wait succeeds keeps it.
    fixture
        .table
        .drop_cells(keyspace, cell.clone(), cell, version(7))
        .expect("drop cells");
    let stored = rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true))
        .expect("the durable clear must store");
    assert!(stored.stored, "the pass stores once the owners synced");
    fixture.reopen();
    assert!(
        fixture.indexed(4).is_none(),
        "the stored clear removes the key"
    );
}

#[test]
fn a_forced_pass_that_moves_the_cut_is_an_ordinary_store() {
    let fixture = Fixture::new("hybrid-snapshot-store");
    fixture.put(5);
    fixture.advance(6);
    let pass = rebuild_control_region(
        &fixture.table,
        Some((version(6), version(6))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("snapshot");
    assert!(pass.stored, "a moved cut must write a region");
    assert!(!pass.forced, "the cut moved, so this is an ordinary store");
    assert_eq!(pass.cut, version(6));
    assert_eq!(fixture.table.stored_cut(), version(6));
}

#[test]
fn a_dirty_unflushed_cell_below_the_head_holds_the_cut_back() {
    // This asserts the region CUT, not recovery: the fixture has no owners, so
    // the claim "recovery replays the put" is executed only by the owners-level
    // test. The production line under test is
    // `cut = head.min(snapshot.replay_from)`. A put at v3 is below the head v5
    // but newer than its cell's last flush, and the cell is not stale by byte
    // age, so the cadence pass does not flush it. Native stores the minimum
    // cell frontier as the region cut, so recovery replays the put; headed at
    // the head instead, the put would be in neither a blob nor the replay range.
    // The cut assertion is the negative control — the unfixed pass stores
    // `version(5)` here.
    let mut fixture = Fixture::new("hybrid-snapshot-dirty-cell");
    // A non-zero byte counter keeps the cell's byte age above the stale
    // threshold (which is zero while the counter is below the unload window).
    fixture.cuts.add_bytes(1 << 20);
    fixture.put(3);
    fixture.advance(5);
    let pass =
        rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("cadence pass");
    assert!(
        pass.stored,
        "the dirty cell's frontier is above the empty region"
    );
    assert!(
        pass.cut < version(5),
        "the region must not be headed above a dirty unflushed cell"
    );
    assert!(pass.cut <= version(3), "the cut is the cell's own frontier");
    assert_eq!(fixture.table.stored_cut(), pass.cut);

    // Once the cell is flushed (a forced pass flushes every dirty cell) the cut
    // moves to the head and the put is in a blob: a reopen recovers it with no
    // replay at all.
    let flushed = rebuild_control_region(
        &fixture.table,
        Some((version(5), version(5))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("flush");
    assert!(flushed.stored && !flushed.forced);
    assert_eq!(flushed.cut, version(5));
    fixture.reopen();
    assert_eq!(fixture.table.stored_cut(), version(5));
    assert!(
        fixture.indexed(3).is_some(),
        "the flushed put must be in a blob"
    );
}

/// Writes flushed while a pass runs lie above its head. The stored region names
/// through them in `stored_head`, which is what the open compares with the
/// recovered end, and reopens with them.
///
/// Negative control: store the head as `stored_head`: it is below the cell's
/// frontier.
#[test]
fn a_flush_during_a_pass_is_covered_by_stored_head() {
    let mut fixture = Fixture::eager("hybrid-snapshot-flush-during-pass");
    fixture.put(3);
    fixture.advance(4);
    let (entered, resume) = fixture.table.pause_next_pass();
    let pass = std::thread::scope(|scope| {
        // Owned here so a failed assertion releases the pass.
        let resume = resume;
        let table = Arc::clone(&fixture.table);
        let pass = scope.spawn(move || table.snapshot().expect("pass"));
        entered
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the pass parked");
        fixture.put(5);
        fixture.advance(6);
        resume.send(()).expect("resume the pass");
        pass.join().expect("pass thread")
    });
    assert!(pass.stored, "{pass:?}");
    let path = fixture.dir.path().join(crate::db::CONTROL_REGION_FILE);
    let region = HybridRegionStore::read(&path)
        .expect("read the region")
        .expect("a stored region");
    let newest = region
        .region
        .snapshot()
        .iter_cells()
        .map(|cell| cell.last_processed)
        .max()
        .expect("cells");
    assert_eq!(
        pass.cut,
        version(4),
        "premise: the head is below the writes"
    );
    assert_eq!(
        newest,
        version(6),
        "premise: the pass flushed the late write"
    );
    assert_eq!(region.stored_head, newest);
    fixture.reopen();
    assert_eq!(fixture.table.opened_stored_head(), newest);
    assert_eq!(
        fixture.indexed(5).map(|position| position.batch()),
        Some(version(5))
    );
}

#[test]
fn a_pass_that_fails_at_a_boundary_stores_nothing() {
    // Both modes: the ordinary cadence pass (eager fixture, threshold = byte
    // age) and the forced pass (threshold = byte position). Each must reach
    // every boundary and leave the previous region untouched.
    for force in [false, true] {
        for boundary in [
            SnapshotBoundary::AfterFlush,
            SnapshotBoundary::AfterDurableTarget,
            SnapshotBoundary::AfterDrain,
            SnapshotBoundary::AfterIndexSync,
        ] {
            let mut fixture = Fixture::eager("hybrid-snapshot-crash");
            let pass = |fixture: &Fixture, frontier: u64| {
                if force {
                    rebuild_control_region(
                        &fixture.table,
                        Some((version(frontier), version(frontier))),
                        &[],
                        &[],
                        |_| Ok(true),
                    )
                } else {
                    rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true))
                }
            };
            // A stored baseline first: this fixture has no owners, so a reopen
            // can only recover what a region already names. The crash must then
            // hit a later pass that would have moved the cut.
            fixture.put(3);
            fixture.advance(4);
            let baseline = pass(&fixture, 4).expect("baseline");
            assert!(baseline.stored);
            let stored_before = fixture.table.stored_cut();
            assert_eq!(stored_before, version(4));
            let indexed_before = fixture.indexed(3);
            assert_eq!(
                indexed_before.map(|position| position.batch()),
                Some(version(3)),
                "the baseline region must make the put resolvable"
            );

            // The later pass flushes every dirty cell in either mode, so its cut
            // moves and every boundary after the no-op decision is reachable.
            fixture.put(5);
            fixture.advance(6);
            inject_snapshot_fault(boundary);
            let error = pass(&fixture, 6)
                .err()
                .unwrap_or_else(|| panic!("{boundary:?} (force={force}) must abort the pass"));
            assert!(error.to_string().contains("injected snapshot crash"));
            // The old region is intact and still names the baseline cut.
            assert_eq!(fixture.table.stored_cut(), stored_before);
            assert_eq!(fixture.indexed(3), indexed_before);
            // Reopening from it reaches the same index state; the crash cost a
            // pass, not data. (No owners here, so the value itself is out of
            // scope; the position the stored region resolves to is the
            // observable.)
            fixture.reopen();
            assert_eq!(fixture.table.stored_cut(), stored_before);
            assert_eq!(fixture.indexed(3), indexed_before);
        }
    }
}

#[test]
fn a_latch_below_the_stored_cut_does_not_lower_a_clean_cell() {
    // The checkpoint pin race: a reader latch ends up below the stored head. The
    // native snapshot advances a clean cell to the loader's `last_processed()`
    // only when that value is not below the cell's own, so a held latch cannot
    // lower the cut: the cadence pass is an unmoved cut (no store, no deferral)
    // and a forced pass is a forced re-cover at the stored cut, not an error.
    // A dirty cell below the stored cut with a concurrent latch is handled by
    // the forced pass's after-head deferral, never a fatal error.
    let fixture = Fixture::eager("hybrid-snapshot-low-latch");
    fixture.put(3);
    fixture.advance(4);
    let baseline =
        rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("baseline");
    assert!(baseline.stored);
    assert_eq!(baseline.cut, version(4));
    let fronts = fixture.table.stored_fronts().to_vec();
    let deferrals = fixture.table.snapshot_latch_deferrals();

    let latch = fixture.cuts.pin_cut(version(2));
    let cadence =
        rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("cadence pass");
    assert!(!cadence.stored, "an unmoved cut adds nothing to store");
    assert_eq!(cadence.cut, version(4));
    assert_eq!(
        fixture.table.snapshot_latch_deferrals(),
        deferrals,
        "a latch below the head must not lower a clean cell, so no deferral"
    );
    assert_eq!(fixture.table.stored_fronts(), fronts.as_slice());
    let forced = rebuild_control_region(
        &fixture.table,
        Some((version(4), version(4))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("a forced pass re-covers the stored cut");
    assert!(forced.stored && forced.forced, "{forced:?}");
    assert_eq!(forced.cut, version(4));
    assert_eq!(fixture.table.stored_cut(), version(4));
    drop(latch);
}

#[test]
fn a_pass_with_no_advance_keeps_the_region_identical() {
    // A cut that did not move must not rewrite the region: the stored cut and
    // every per-stream front stay exactly as the previous store left them.
    let fixture = Fixture::new("hybrid-snapshot-noop");
    fixture.put(6);
    fixture.advance(7);
    let first = rebuild_control_region(
        &fixture.table,
        Some((version(7), version(7))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("first");
    assert!(first.stored);
    let fronts = fixture.table.stored_fronts().to_vec();
    let deferrals = fixture.table.snapshot_latch_deferrals();
    // Nothing advanced and every cell is clean, so the snapshot's frontier is
    // the stored cut again.
    let again = rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true))
        .expect("no-op snapshot");
    assert!(
        !again.stored,
        "an unchanged cut must not rewrite the region"
    );
    assert_eq!(again.cut, first.cut);
    assert_eq!(fixture.table.stored_cut(), first.cut);
    assert_eq!(fixture.table.stored_fronts(), fronts.as_slice());
    assert_eq!(
        fixture.table.snapshot_latch_deferrals(),
        deferrals,
        "an unmoved cut is not a latch deferral"
    );
}

#[test]
fn two_deferrals_under_a_dirty_cell_below_stored_are_counted() {
    // A dirty cell whose FIRST write lies below the stored head: a cell that was
    // empty when the region was stored (a second cell here) gets an older
    // version, as a relocation re-point into an evicted cell would. A cell that
    // already has a flushed blob keeps its own, higher frontier when it is
    // dirtied (so that case never lowers the cut). The cadence pass does not
    // flush the new cell (its byte age is below the stale window), so its
    // frontier is its own anchor and the pass cut falls below the stored cut:
    // each such pass is a deferral. Each one must leave the region file and the
    // stored fronts byte-identical, and each must be counted, so a cell stuck
    // below the head is visible instead of silently holding every later
    // snapshot back.
    //
    // A reader latch cannot produce this state any more: a clean cell is never
    // lowered by a held latch (see
    // `a_latch_below_the_stored_cut_does_not_lower_a_clean_cell`).
    let fixture = Fixture::with_shape(
        "hybrid-snapshot-deferrals",
        HybridIndexConfig::for_tests(),
        two_cell_shape(),
    );
    // A non-zero byte counter keeps every cell's byte age above the stale
    // threshold, so the cadence pass leaves a dirty cell alone.
    fixture.cuts.add_bytes(1 << 20);
    fixture.put(3);
    fixture.advance(4);
    let baseline = rebuild_control_region(
        &fixture.table,
        Some((version(4), version(4))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("baseline");
    assert!(baseline.stored && !baseline.forced);
    assert_eq!(baseline.cut, version(4));
    // The older version lands in the other, still empty cell. The premise
    // "different cells" is asserted through the table's own routing, not
    // through key parity or bit patterns.
    assert_ne!(
        fixture.cell_of(3),
        fixture.cell_of(254),
        "premise: the baseline key and the older key are in different cells"
    );
    fixture.put_key(2, 254, 300);
    let region_file = |fixture: &Fixture| {
        std::fs::read(fixture.table.region().lock().path()).expect("region file")
    };
    let bytes = region_file(&fixture);
    let fronts = fixture.table.stored_fronts().to_vec();
    let before = fixture.table.snapshot_latch_deferrals();

    for round in 0..2 {
        let pass = rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true))
            .expect("deferred pass");
        assert!(!pass.stored, "round {round}: nothing the region could add");
        assert_eq!(pass.cut, baseline.cut, "round {round}");
        assert_eq!(
            fixture.table.snapshot_latch_deferrals(),
            before + round + 1,
            "round {round}: each deferral must be counted"
        );
    }
    assert_eq!(
        region_file(&fixture),
        bytes,
        "the region file must not change"
    );
    assert_eq!(fixture.table.stored_fronts(), fronts.as_slice());
    assert_eq!(fixture.table.stored_cut(), baseline.cut);
    // A forced pass flushes the dirty cell, so the cut is the stored one again
    // and the pass is a forced re-cover, never a deferral.
    let forced = rebuild_control_region(
        &fixture.table,
        Some((baseline.cut, baseline.cut)),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("forced");
    assert!(forced.stored && forced.forced, "{forced:?}");
    assert_eq!(fixture.table.snapshot_latch_deferrals(), before + 2);
}

#[test]
fn a_completed_pass_survives_a_reopen() {
    let mut fixture = Fixture::new("hybrid-snapshot-reopen");
    fixture.put(4);
    fixture.advance(5);
    let pass = rebuild_control_region(
        &fixture.table,
        Some((version(5), version(5))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("snapshot");
    assert!(pass.stored);
    let indexed = fixture.indexed(4);
    assert_eq!(
        indexed.map(|position| position.batch()),
        Some(version(4)),
        "the snapshot must keep the put resolvable"
    );
    fixture.reopen();
    assert_eq!(fixture.table.stored_cut(), pass.cut);
    assert_eq!(fixture.indexed(4), indexed);
}

#[test]
fn a_held_latch_keeps_the_cut_below_the_published_but_unstored_extent() {
    // A reader holds a checkpoint at v3 while v4 is published and applied up to
    // v6. The pass runs under the latch, so its flush frontier — and therefore
    // the region cut, the owner drain point and the stored fronts — stay at or
    // below v3: the put at v4 is in no stored blob and must stay inside the
    // replay range. Naming a cut at the head (v6) here would drop it after a
    // crash. With owners the stored fronts start at that extent; this fixture
    // has none, so the observable is the cut itself.
    let mut fixture = Fixture::new("hybrid-snapshot-latch");
    fixture.put(2);
    fixture.advance(3);
    let latch = fixture.cuts.pin_cut(version(3));
    fixture.put(4);
    fixture.advance(6);
    let held = rebuild_control_region(
        &fixture.table,
        Some((version(3), version(3))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("held pass");
    assert!(
        held.cut <= version(3),
        "a held latch must keep the region cut below the unstored extent"
    );
    assert!(fixture.table.stored_cut() <= version(3));

    // Releasing the latch lets the next pass flush through the head: the cut
    // follows, and the put at v4 is in a blob a reopen can serve.
    drop(latch);
    let released = rebuild_control_region(
        &fixture.table,
        Some((version(6), version(6))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("released pass");
    assert_eq!(released.cut, version(6));
    fixture.reopen();
    assert!(
        fixture.indexed(4).is_some(),
        "the flushed put must be in a blob"
    );
}
