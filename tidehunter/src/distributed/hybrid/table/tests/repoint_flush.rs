//! The write of a cell that a relocation pass runs after its re-points.

use super::*;
use crate::key_shape::KeySpaceConfig;
use crate::relocation::Decision;

/// The pass's write cleans as a flusher's does: a promotion in a filtered
/// keyspace drops the entries whose files are retired.
///
/// Negative control: give the write the table's `HybridLoader`, which reports
/// nothing reclaimed, and the entry of key 1 stays.
#[test]
fn a_re_point_write_drops_reclaimed_entries_as_a_flusher_does() {
    let dir = tempdir::TempDir::new("hybrid-repoint-flush").expect("scratch directory");
    let cuts = CutSources::new(1);
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config(
        "k",
        4,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_, _| Decision::Keep),
    );
    // Every write of the cell promotes, and the store unloads it.
    let config = HybridIndexConfig {
        l0_max_entries: Some(0),
        snapshot_unload_threshold: 0,
        ..HybridIndexConfig::for_tests()
    };
    let table = HybridTable::open(
        dir.path(),
        Arc::new(builder.build()),
        &config,
        cuts.clone(),
        Metrics::new(),
        &[0, 1],
    )
    .expect("open table");
    let fixture = Fixture { dir, table, cuts };
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.publish(RecordKind::Put, 2, 2, 200);
    fixture.table.advance_applied(version(3));
    fixture
        .table
        .snapshot_for_relocation(version(3))
        .expect("the store promotes the cell");

    // Key 1's file is gone: its entry is below the retired start.
    fixture.table.locations().raise_retired_start(0, 1, 150);
    assert!(
        fixture
            .table
            .locations()
            .below_retired_start(0, member_offset(100)),
        "premise: location 0 is stream (0, 1)"
    );
    let ks = fixture.ks();
    let key = [2; 4];
    let cell = fixture.table.shape().ks(ks).cell_id(&key);
    let reduced = Bytes::copy_from_slice(fixture.table.shape().ks(ks).reduce_key(&key).as_ref());
    let old = fixture.get(2, version(3)).expect("indexed");
    let new = old
        .moved_to(0, position(2, 700).offset(), position(2, 700).len())
        .expect("valid copy");
    fixture
        .table
        .relocation_apply(
            ks,
            &cell,
            RelocationApply::Repoint(&[(reduced, old, new)]),
            &[(0, 1, 500)],
        )
        .expect("re-point");
    fixture
        .table
        .flush_repointed_cell(ks, &cell)
        .expect("the pass writes the cell");

    let dropped = fixture.get(1, version(5));
    assert!(dropped.is_none(), "the reclaimed entry stayed: {dropped:?}");
    let moved = fixture.get(2, version(5)).expect("the moved value");
    assert!(moved.same_physical(&new), "{moved:?} != {new:?}");
}
