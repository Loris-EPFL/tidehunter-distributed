//! Overwrites drop the versions no read can reach
//! (`IndexTable::insert_settled`): the newest one below the flush frontier and
//! everything above it stays.

use super::{Layout, Order, TARGETS, publish, seen, small_config, version};
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::table::RelocationApply;
use minibytes::Bytes;

/// `keys` keys of one cell, unloading enabled.
fn fixture(name: &str, keys: usize, config: HybridIndexConfig) -> Order {
    Order::new(
        name,
        Layout {
            keys,
            mutexes: 1,
            value_cache: 0,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        config,
    )
}

/// Every version the in-memory overlays hold.
fn versions(fixture: &Order) -> usize {
    fixture.table.large_table().data_position_count_for_test()
}

#[test]
fn overwrites_keep_two_versions_of_a_key() {
    let fixture = fixture("hybrid-superseded", 4, small_config());
    // Single puts are inserted at once; a batch waits for a promotion.
    for sequence in 1..200 {
        if sequence % 2 == 0 {
            fixture.put(sequence, 0);
        } else {
            fixture.publish(sequence, &[(0, false), (1, false)]);
        }
        fixture.applied(sequence + 1);
        assert_eq!(fixture.live(0), Some((sequence, 0)));
    }
    assert!(versions(&fixture) <= 4, "{} versions", versions(&fixture));
}

/// The version a checkpoint reads stays through overwrites, a flat promotion,
/// flushes and a relocation re-point; once the checkpoint is gone, overwrites
/// collapse again.
#[test]
fn a_held_checkpoint_keeps_its_version_through_promotion_flush_and_relocation() {
    let mut fixture = fixture("hybrid-superseded-checkpoint", 4, small_config());
    let write = |fixture: &Order, sequence: u64| {
        fixture.put(sequence, 0);
        fixture.applied(sequence + 1);
    };
    for sequence in 1..4 {
        write(&fixture, sequence);
    }
    let (cut, latch) = fixture.table.pin_checkpoint();
    assert_eq!(cut, version(4));
    for sequence in 4..20 {
        write(&fixture, sequence);
    }
    // Version 3, which the checkpoint reads, and the 16 above its cut.
    assert_eq!(versions(&fixture), 17);
    let read = |fixture: &Order| fixture.position(0, cut).batch();
    assert_eq!(read(&fixture), version(3));
    fixture
        .table
        .large_table()
        .test_promote_flat_force(&*fixture.table);
    write(&fixture, 20);
    assert_eq!(read(&fixture), version(3), "after a flat promotion");
    fixture.flush();
    assert_eq!(read(&fixture), version(3), "after a flush");
    assert_eq!(fixture.scan(Some(cut)).into_values().next(), Some((3, 0)));

    let original = fixture.position(0, cut);
    let moved = original
        .moved_to(0, 900_000, original.len())
        .expect("valid moved position");
    let cell = fixture.cell(0);
    fixture
        .table
        .relocation_view(fixture.ks, &cell, fixture.table.last_processed())
        .expect("relocation view");
    let updates = [(Bytes::from(fixture.reduced(0)), original, moved)];
    fixture
        .table
        .relocation_apply(
            fixture.ks,
            &cell,
            RelocationApply::Repoint(&updates),
            &[(0, 1, 100_000)],
        )
        .expect("relocation apply");
    write(&fixture, 21);
    assert_eq!(
        fixture.position(0, cut).offset(),
        moved.offset(),
        "the checkpoint reads the copy of its version"
    );
    fixture.flush();
    assert_eq!(fixture.position(0, cut).offset(), moved.offset());
    assert_eq!(fixture.live(0), Some((21, 0)));
    drop(latch);

    write(&fixture, 22);
    write(&fixture, 23);
    assert!(versions(&fixture) <= 2, "{} versions", versions(&fixture));
    fixture.flush();
    fixture.reopen();
    assert_eq!(fixture.live(0), Some((23, 0)));
}

/// Writes after the relocation scan cut drop the version the pass would have
/// copied, so its view shows an older row of the on-disk levels. The re-point
/// of that row never brings a deleted key back.
#[test]
fn a_stale_row_in_a_relocation_view_never_revives_a_deleted_key() {
    for l0_max_entries in [None, Some(8)] {
        let case = format!("l0 max {l0_max_entries:?}");
        let mut fixture = fixture(
            "hybrid-superseded-stale-view",
            64,
            HybridIndexConfig {
                l0_max_entries,
                ..small_config()
            },
        );
        let baseline: Vec<_> = (0..64).map(|key| (key, false)).collect();
        fixture.publish(1, &baseline);
        fixture.applied(2);
        fixture.flush();
        let original = fixture.position(0, version(2));
        fixture.put(2, 0);
        fixture.applied(3);
        let scan_cut = fixture.table.last_processed();
        fixture.delete(3, 0);
        fixture.applied(4);
        // Drops version 2: the delete is below the applied cut.
        fixture.delete(4, 0);
        fixture.applied(5);
        assert_eq!(fixture.live(0), None, "{case}");

        let cell = fixture.cell(0);
        let view = fixture
            .table
            .relocation_view(fixture.ks, &cell, scan_cut)
            .expect("relocation view");
        assert_eq!(
            view.get(&fixture.reduced(0)).map(|found| found.batch()),
            Some(version(1)),
            "{case}: premise, the view shows the superseded row"
        );
        let moved = original
            .moved_to(0, 15_000, original.len())
            .expect("valid moved position");
        let updates = [(Bytes::from(fixture.reduced(0)), original, moved)];
        fixture
            .table
            .relocation_apply(
                fixture.ks,
                &cell,
                RelocationApply::Repoint(&updates),
                &TARGETS,
            )
            .expect("relocation apply");
        assert_eq!(fixture.live(0), None, "{case}: re-pointed");
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), None, "{case}: reopened");
        assert_eq!(fixture.live(1), Some((1, 1)), "{case}");
    }
}

/// Writers overwrite the key between the publication sample and the real latch
/// of a pin. Returns what the pinned cut answers.
fn pinned_read_after_overwrites_in_the_window(name: &str, naive: bool) -> Option<(u64, u32)> {
    let fixture = fixture(name, 4, small_config());
    fixture.put(1, 0);
    fixture.applied(2);
    assert_eq!(fixture.live(0), Some((1, 0)));
    if naive {
        fixture.table.set_naive_pin();
    }
    let table = fixture.table.clone();
    let ks = fixture.ks;
    let keys = fixture.keys.clone();
    fixture.table.set_after_pin_sample(Box::new(move || {
        for sequence in 2..5 {
            publish(&table, ks, &keys, sequence, &[(0, false)]);
            table.advance_applied(version(sequence + 1));
        }
    }));
    let (cut, _latch) = fixture.table.pin_checkpoint();
    assert_eq!(cut, version(2));
    seen(&fixture.keys[0], fixture.get(0, cut))
}

#[test]
fn an_insert_racing_a_pin_keeps_the_version_the_pin_reads() {
    assert_eq!(
        pinned_read_after_overwrites_in_the_window("hybrid-superseded-pin", false),
        Some((1, 0)),
    );
}

/// Negative control: without the low latch the writers' frontier passes the
/// cut being pinned, and the version it reads is dropped as superseded.
#[test]
fn an_insert_racing_a_naive_pin_loses_the_version() {
    assert_eq!(
        pinned_read_after_overwrites_in_the_window("hybrid-superseded-naive-pin", true),
        None,
    );
}
