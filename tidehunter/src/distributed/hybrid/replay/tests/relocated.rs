//! Relocation copies: replay reads them and never applies them.

use super::*;

#[test]
fn a_relocated_copy_never_overrides_a_newer_user_write() {
    // K is written at v1, overwritten by the user at vu = 3, and relocation
    // then copies the *old* value to a new place as a durable batch at
    // vR = 5. After a crash the index is rebuilt from the owner WALs: if the
    // copy were replayed it would out-order the user's write and resurrect the
    // stale value. It must be skipped.
    let original = batch(1, &[(KEY, b"old")]);
    let user = batch(3, &[(KEY, b"new")]);
    let copy = relocated_batch(5, &[(KEY, b"old")]);
    let pages =
        ScriptedPages::new().page(0, 1, 0, vec![(original, 0), (user, 128), (copy, 256)], None);
    let source = source(pages, |_| true, &[front(0, 1, 0)]).expect("source");
    let (writers, outcome) = last_writers(source);
    assert_eq!(
        writers.get(KEY.as_slice()),
        Some(&version(3)),
        "the user's write at vu must stay the winner"
    );
    assert_eq!(outcome.relocated_skipped, 1);
    assert_eq!(outcome.merged, 3);
    // The copy's version is a processed no-op: the cut moves past it instead of
    // stalling at the last published batch.
    assert_eq!(outcome.applied, Some(version(5)));
}

#[test]
fn replay_counts_relocated_copies_and_excludes_range_clears() {
    let ordinary = batch(1, &[(KEY, b"ordinary")]);
    let copy = relocated_batch(2, &[(KEY, b"old")]);
    let shape = shape();
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let clear = CompleteBatch::new(
        &shape,
        [7; 16],
        version(3),
        vec![Mutation::DropCells {
            keyspace,
            first_cell: CellId::Integer(0),
            last_cell: CellId::Integer(0),
        }],
        limits(),
    )
    .expect("range clear");
    let expected = u64::from(address(0, 0, &ordinary).len) + u64::from(address(0, 128, &copy).len);
    let pages = ScriptedPages::new().page(
        0,
        1,
        0,
        vec![(ordinary, 0), (copy, 128), (clear, 256)],
        None,
    );
    let fronts = [front(0, 1, 0)];
    let locations = locations_for(&fronts, &[(0, 1)]);
    let source = HybridReplaySource::new(
        pages,
        |_| true,
        &fronts,
        &[(0, 1)],
        NO_CUT,
        NO_CUT,
        8,
        64,
        &locations,
    )
    .expect("source");
    let (_, outcome) = drain(source);
    assert_eq!(
        outcome.tail_value_bytes, expected,
        "the counter counts the point batch and the relocated copy, not the range clear"
    );
}

#[test]
fn without_the_relocated_flag_the_stale_copy_resurrects() {
    // Negative control for the test above: the same content at the same version
    // as an ordinary batch is applied, and out-orders the user's write. The
    // `is_relocated` skip is the only thing that prevents it.
    let original = batch(1, &[(KEY, b"old")]);
    let user = batch(3, &[(KEY, b"new")]);
    let copy = batch(5, &[(KEY, b"old")]);
    let pages =
        ScriptedPages::new().page(0, 1, 0, vec![(original, 0), (user, 128), (copy, 256)], None);
    let source = source(pages, |_| true, &[front(0, 1, 0)]).expect("source");
    let (writers, outcome) = last_writers(source);
    assert_eq!(writers.get(KEY.as_slice()), Some(&version(5)));
    assert_eq!(outcome.relocated_skipped, 0);
}

#[test]
fn a_relocated_copy_the_filter_refuses_is_discarded_not_skipped() {
    // Version B decides first: a relocated copy above the acknowledged prefix is
    // a discarded batch, so it neither counts as a skip nor advances `applied`.
    let user = batch(3, &[(KEY, b"new")]);
    let copy = relocated_batch(5, &[(KEY, b"old")]);
    let pages = ScriptedPages::new().page(0, 1, 0, vec![(user, 0), (copy, 128)], None);
    let source = source(pages, below(5), &[front(0, 1, 0)]).expect("source");
    let (writers, outcome) = last_writers(source);
    assert_eq!(writers.get(KEY.as_slice()), Some(&version(3)));
    assert_eq!(outcome.discarded, 1);
    assert_eq!(outcome.relocated_skipped, 0);
    assert_eq!(outcome.applied, Some(version(3)));
}
