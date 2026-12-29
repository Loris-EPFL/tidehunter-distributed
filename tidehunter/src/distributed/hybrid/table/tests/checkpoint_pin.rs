//! Pinning a checkpoint against concurrent flushers and passes.

use super::*;

/// What a flusher samples, through production code: `min(applied,
/// lowest held latch)`.
fn flusher_frontier(fixture: &Fixture) -> BatchVersion {
    fixture.table.last_processed()
}

/// A fixture with one published put, the watermark at `3` and a pin whose hook
/// runs where concurrent writers and a flusher would act: `applied` moves to
/// `9` and `window` observes the table.
fn pin_with_window<T: Send + 'static>(
    name: &str,
    naive: bool,
    window: impl Fn(&HybridTable) -> T + Send + Sync + 'static,
) -> (
    Fixture,
    BatchVersion,
    crate::distributed::hybrid::loader::CutLatch,
    T,
) {
    let fixture = Fixture::new(name);
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(3));
    if naive {
        fixture.table.set_naive_pin();
    }
    let seen = Arc::new(Mutex::new(None));
    let cuts = fixture.cuts.clone();
    let table = fixture.table.clone();
    let observed = Arc::clone(&seen);
    fixture.table.set_after_pin_sample(Box::new(move || {
        cuts.set_applied(version(9));
        *observed.lock() = Some(window(&table));
    }));
    let (cut, latch) = fixture.table.pin_checkpoint();
    let observed = seen.lock().take().expect("the hook ran");
    (fixture, cut, latch, observed)
}

#[test]
fn a_flusher_between_the_sample_and_the_latch_cannot_promote_past_the_cut() {
    // Writers keep publishing between the publication sample and the real latch:
    // `applied` moves past the sample, and a flusher computes its
    // frontier right there.
    let (fixture, cut, latch, frontier) =
        pin_with_window("hybrid-table-pin-race", false, |table: &HybridTable| {
            table.last_processed()
        });
    assert_eq!(
        cut,
        version(3),
        "the sample is the watermark before the writers moved"
    );
    assert!(
        frontier <= cut,
        "a frontier computed in the window must not pass the cut: {frontier:?} > {cut:?}",
    );
    assert_eq!(
        flusher_frontier(&fixture),
        cut,
        "once latched, the frontier is clamped at the cut",
    );
    drop(latch);
}

/// Negative control, through production code: the naive order (sample, then
/// latch) has the window the low latch closes, and the flusher's frontier
/// passes the cut in it.
#[test]
fn the_naive_sample_then_latch_pin_lets_a_flusher_pass_the_cut() {
    let (_fixture, cut, _latch, frontier) =
        pin_with_window("hybrid-table-pin-naive", true, |table: &HybridTable| {
            table.last_processed()
        });
    assert!(
        frontier > cut,
        "without the low latch the frontier passes the cut: {frontier:?}",
    );
}

#[test]
fn a_cadence_or_forced_pass_inside_the_none_window_stores_nothing_past_the_cut() {
    // Both passes run in the window with writers already past the sample.
    let pass = |table: &HybridTable| {
        let cadence = table.snapshot().expect("cadence pass");
        // A relocation scan cut above the clamp: refused while the NONE latch
        // holds the clamp at NONE.
        let forced = table
            .snapshot_for_relocation(version(3))
            .expect("forced pass");
        (cadence, forced, table.stored_cut())
    };
    let (_fixture, cut, _latch, (cadence, forced, stored)) =
        pin_with_window("hybrid-table-pin-passes", false, pass);
    assert!(!cadence.stored && !forced.stored, "{cadence:?} {forced:?}");
    assert!(
        forced.promotion_cut <= cut,
        "the forced pass's flush clamp passed the cut: {:?}",
        forced.promotion_cut
    );
    assert!(
        stored <= cut,
        "a region was stored past the pin: {stored:?} > {cut:?}"
    );
}

#[test]
fn the_same_passes_with_the_naive_pin_store_past_the_cut() {
    let pass = |table: &HybridTable| {
        let cadence = table.snapshot().expect("cadence pass");
        let forced = table
            .snapshot_for_relocation(version(3))
            .expect("forced pass");
        (cadence, forced, table.stored_cut())
    };
    let (_fixture, cut, _latch, (cadence, forced, stored)) =
        pin_with_window("hybrid-table-pin-passes-naive", true, pass);
    assert!(
        cadence.stored || forced.stored,
        "the control must reach a store: {cadence:?} {forced:?}"
    );
    assert!(
        stored > cut || forced.promotion_cut > cut,
        "without the low latch a pass promotes past the cut"
    );
}

#[test]
fn a_forced_relocation_store_is_refused_above_the_flush_clamp() {
    let fixture = Fixture::new("hybrid-table-relocation");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(4));
    // The baseline flushes the dirty cell, so the stored region names the head
    // itself and the later forced pass re-covers the same cut. (A baseline taken
    // with the cadence pass would leave the cell dirty, name its frontier `2`,
    // and the forced pass below would then move the cut: an ordinary store, see
    // `a_forced_pass_whose_cut_moved_is_an_ordinary_store`.)
    let baseline = fixture
        .table
        .snapshot_for_relocation(version(4))
        .expect("baseline");
    assert_eq!(baseline.cut, version(4));
    let (_, latch) = fixture.table.pin_checkpoint();
    fixture.table.advance_applied(version(9));
    // The latch holds the clamp at 4: a scan cut of 6 cannot be covered, so the
    // pass defers instead of promoting past the held cut.
    let deferred = fixture
        .table
        .snapshot_for_relocation(version(6))
        .expect("deferral is not an error");
    assert!(!deferred.stored && !deferred.forced);
    assert_eq!(deferred.promotion_cut, version(4));
    let covered = fixture
        .table
        .snapshot_for_relocation(version(4))
        .expect("a scan cut at the clamp is covered");
    assert!(covered.stored && covered.forced);
    assert!(covered.promotion_cut >= version(4));
    drop(latch);
}

/// A24: a forced pass whose cut moved is an ordinary store; `forced` is set
/// only when the same cut is re-covered.
#[test]
fn a_forced_pass_whose_cut_moved_is_an_ordinary_store() {
    let fixture = Fixture::new("hybrid-table-forced-moved");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(4));
    // The cadence pass leaves the fresh cell dirty: the region names its
    // anchor, which is bounded by the loader's `last_processed` at the first
    // insert (S4e `anchor_cut`: `min(first batch, bound)`), here the start of
    // the epoch `0`, below the put's batch `2`.
    let baseline = fixture.table.snapshot().expect("baseline");
    assert_eq!(baseline.cut, version(0));
    let moved = fixture
        .table
        .snapshot_for_relocation(version(4))
        .expect("forced pass");
    assert!(moved.stored, "the cut moved from 2 to the flushed head");
    assert!(!moved.forced, "a moved cut is an ordinary store");
    assert_eq!(moved.cut, version(4));
    assert_eq!(moved.promotion_cut, moved.cut);
}

/// Single-flight of the snapshot pass: every entry point (`snapshot`,
/// `snapshot_for_relocation`; the flush, the shutdown snapshot, the cadence
/// thread and the named force rebuild all call one of the two) takes
/// `TableInner::pass` first. A parked pass holds it, and the next pass runs
/// after it on the fresh stored cut instead of racing it.
///
/// Negative control (mutation run): remove the `pass_lock()` use in
/// `rebuild_control_region` and the `try_lock` assertion fails. That assertion
/// is the deterministic control; the second pass below is a smoke test of the
/// outcome (a thread that only starts after the first pass resumed would also
/// succeed without the lock), and without the lock a pass that overlaps fails
/// with "last_position regressed".
#[test]
fn a_parked_pass_holds_the_single_flight_lock_and_the_next_pass_runs_after_it() {
    let fixture = Fixture::new("hybrid-table-single-flight");
    fixture.publish(RecordKind::Put, 1, 2, 100);
    fixture.table.advance_applied(version(3));
    let (entered, resume) = fixture.table.pause_next_pass();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| fixture.table.snapshot());
        entered
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the first pass parked after choosing its head");
        assert!(
            fixture.table.pass_lock().try_lock().is_none(),
            "a pass in flight holds the single-flight lock"
        );
        let second = scope.spawn(|| fixture.table.snapshot_for_relocation(version(3)));
        fixture.table.advance_applied(version(5));
        resume.send(()).expect("resume the first pass");
        let first = first.join().expect("first thread").expect("first pass");
        let second = second.join().expect("second thread").expect("second pass");
        assert!(first.stored);
        assert!(
            second.cut >= first.cut,
            "the second pass starts from the first one's stored cut: {first:?} {second:?}"
        );
        assert_eq!(fixture.table.stored_cut(), second.cut);
    });
}

/// Passes of every kind in parallel with publication: none fails, none
/// regresses the stored cut. (A smoke test of the lock; the parked-pass test
/// above is the deterministic one.)
#[test]
fn concurrent_forced_and_cadence_passes_all_complete() {
    let fixture = Fixture::new("hybrid-table-pass-storm");
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let passes: Vec<_> = (0..4u8)
            .map(|kind| {
                let fixture = &fixture;
                let done = &done;
                scope.spawn(move || {
                    let mut results = Vec::new();
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        let pass = if kind % 2 == 0 {
                            fixture.table.snapshot()
                        } else {
                            let q = fixture.table.last_processed();
                            fixture.table.snapshot_for_relocation(q)
                        };
                        results.push(pass);
                    }
                    results
                })
            })
            .collect();
        for sequence in 2..60u64 {
            fixture.publish(
                RecordKind::Put,
                (sequence % 200) as u8,
                sequence,
                sequence * 128,
            );
            fixture.table.advance_applied(version(sequence + 1));
        }
        done.store(true, std::sync::atomic::Ordering::Release);
        for pass in passes {
            for result in pass.join().expect("pass thread") {
                result.expect("every pass completes with its own store or a no-op");
            }
        }
    });
    let stored = fixture.table.stored_cut();
    assert!(stored <= fixture.table.current(), "{stored:?}");
}
