//! Forced stores: covering a relocation's scan cut, and deferring.

use super::*;

#[test]
fn a_forced_store_defers_when_a_checkpoint_latch_holds_head_below_promotion() {
    let fixture = Fixture::eager("hybrid-snapshot-forced-head-defer");
    fixture.put(4);
    fixture.advance(5);
    let first = rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true))
        .expect("initial cadence pass");
    assert!(first.stored, "the initial cut must store a region");
    assert_eq!(fixture.table.stored_cut(), version(5));

    fixture.cuts.set_published(version(8));
    fixture.cuts.set_applied(version(8));
    let latch = fixture.cuts.pin_cut(version(6));
    let deferred = rebuild_control_region(
        &fixture.table,
        Some((version(8), version(8))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("a lower held latch must defer the forced pass, not fail it");
    assert!(
        !deferred.stored,
        "the forced pass cannot store past the held head: {deferred:?}"
    );
    assert_eq!(deferred.cut, version(5));
    assert_eq!(deferred.promotion_cut, version(8));
    drop(latch);
}

#[test]
fn a_forced_store_defers_a_captured_drop_floor_and_keeps_the_old_region() {
    let mut fixture = Fixture::eager("hybrid-snapshot-drop-cells-forced");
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
    let deferred = rebuild_control_region(
        &fixture.table,
        Some((version(6), version(6))),
        &[],
        &[],
        |_| Ok(false),
    )
    .expect("the forced pass defers instead of failing");
    assert!(
        !deferred.stored,
        "a forced store must not write a clear the owners did not sync: {deferred:?}"
    );
    assert_eq!(
        fixture.table.stored_cut(),
        version(5),
        "the previous region remains authoritative"
    );
    fixture.reopen();
    assert!(
        fixture.indexed(4).is_some(),
        "the deferred forced store must leave the old key readable"
    );

    fixture
        .table
        .drop_cells(keyspace, cell.clone(), cell, version(7))
        .expect("drop cells");
    let stored = rebuild_control_region(
        &fixture.table,
        Some((version(6), version(6))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("the durable clear must store");
    assert!(
        stored.stored,
        "the forced pass stores once the owners synced"
    );
    fixture.reopen();
    assert!(
        fixture.indexed(4).is_none(),
        "the durable clear removes the key"
    );
}

#[test]
fn a_forced_store_re_covers_the_same_cut_and_flushes_every_dirty_cell() {
    let mut fixture = Fixture::new("hybrid-snapshot-forced");
    fixture.put(2);
    fixture.advance(3);
    let first = rebuild_control_region(
        &fixture.table,
        Some((version(3), version(3))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("first");
    assert!(first.stored && !first.forced);
    assert_eq!(first.cut, version(3));
    assert_eq!(
        fixture.indexed(2).map(|position| position.offset()),
        Some(128 + MEMBER_FRAME_SHIFT)
    );

    // Dirty a second key below the stored cut — the state a relocation re-point
    // leaves behind. Its byte age is zero, so only a real force-flush promotes
    // it. Nothing advanced, so the forced store lands at the same cut.
    fixture.put_key(2, 9, 300);
    let forced = rebuild_control_region(
        &fixture.table,
        Some((first.cut, first.cut)),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("forced snapshot");
    assert!(forced.stored && forced.forced);
    assert_eq!(forced.cut, first.cut, "a forced store keeps the cut");
    assert_eq!(forced.promotion_cut, first.cut);
    assert!(
        fixture.table.large_table().is_all_clean(),
        "the forced pass must flush every dirty cell"
    );
    assert_eq!(
        fixture.indexed_key(9).map(|position| position.offset()),
        Some(300 + MEMBER_FRAME_SHIFT)
    );
    // The re-covered region persists it: a reopen loads the new cell base.
    fixture.reopen();
    assert_eq!(
        fixture.indexed_key(9).map(|position| position.offset()),
        Some(300 + MEMBER_FRAME_SHIFT),
        "the forced region must persist the re-pointed cell"
    );

    // A forced pass whose cut did advance is an ordinary store.
    fixture.put(4);
    fixture.advance(5);
    let advanced = rebuild_control_region(
        &fixture.table,
        Some((version(5), version(5))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("advanced store");
    assert!(advanced.stored && !advanced.forced);
    assert_eq!(advanced.cut, version(5));
    assert_eq!(advanced.promotion_cut, version(5));

    // A frontier above the published waterline is a caller defect.
    let error = rebuild_control_region(
        &fixture.table,
        Some((version(9), version(9))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect_err("a clamp above the head must fail");
    assert!(
        error
            .to_string()
            .contains("forced promotion cut above the stored target")
    );
}

#[test]
fn a_none_latch_before_the_head_read_defers_a_forced_store() {
    let fixture = Fixture::new("hybrid-snapshot-none-before-head");
    fixture.put(2);
    fixture.advance(3);
    let baseline = rebuild_control_region(
        &fixture.table,
        Some((version(3), version(3))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("baseline");
    assert!(baseline.stored);
    let stored = fixture.table.stored_cut();
    fixture.put(4);
    fixture.advance(5);
    let latch = fixture.cuts.pin_cut(<BatchVersion as IndexCut>::NONE);
    let deferred = rebuild_control_region(
        &fixture.table,
        Some((version(5), version(5))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("a NONE latch defers the forced store");
    assert!(!deferred.stored && !deferred.forced, "{deferred:?}");
    assert_eq!(
        fixture.table.stored_cut(),
        stored,
        "the previous region stays authoritative"
    );
    drop(latch);
    let retry = rebuild_control_region(
        &fixture.table,
        Some((version(5), version(5))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("the next pass stores");
    assert!(retry.stored, "{retry:?}");
    assert_eq!(retry.cut, version(5));
}

#[test]
fn a_none_latch_between_the_head_read_and_flush_defers_a_forced_store() {
    let fixture = Fixture::new("hybrid-snapshot-none-after-head");
    fixture.put(2);
    fixture.advance(3);
    let baseline = rebuild_control_region(
        &fixture.table,
        Some((version(3), version(3))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("baseline");
    assert!(baseline.stored);
    let stored = fixture.table.stored_cut();
    // A dirty re-pointed cell below the stored cut: the after-head latch can
    // make the forced cut fall below stored, which must defer instead of error.
    fixture.put_key(2, 9, 300);
    fixture.put(4);
    fixture.advance(5);
    let (entered, resume) = fixture.table.pause_next_pass();
    std::thread::scope(|scope| {
        let pass = scope.spawn(|| {
            rebuild_control_region(
                &fixture.table,
                Some((version(5), version(5))),
                &[],
                &[],
                |_| Ok(true),
            )
        });
        entered
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the pass parked after choosing its head");
        let latch = fixture.cuts.pin_cut(<BatchVersion as IndexCut>::NONE);
        resume.send(()).expect("resume the parked pass");
        let deferred = pass
            .join()
            .expect("snapshot thread")
            .expect("a NONE latch defers the forced store");
        assert!(!deferred.stored && !deferred.forced, "{deferred:?}");
        assert_eq!(
            fixture.table.stored_cut(),
            stored,
            "the previous region stays authoritative"
        );
        drop(latch);
    });
    let retry = rebuild_control_region(
        &fixture.table,
        Some((version(5), version(5))),
        &[],
        &[],
        |_| Ok(true),
    )
    .expect("the next pass stores");
    assert!(retry.stored, "{retry:?}");
    assert_eq!(retry.cut, version(5));
}
