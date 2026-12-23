//! Relocation scan arithmetic: per-owner span budgets, monotone callback
//! starts, and per-stream terminals and whole-file targets.
//!
//! The pass itself runs on the leased owner fixture; these tests pin the
//! arithmetic that decides what may be reclaimed, where an off-by-one file
//! would either leak capacity or retire live bytes.
use super::*;

const FILE: u64 = 1 << 20;

fn scan(node: usize, partition: u32, generation: u64, from: u64, end: u64) -> StreamScan {
    StreamScan {
        node,
        partition,
        generation,
        from,
        required_end: end,
    }
}

fn cursor(
    scan: StreamScan,
    start: u64,
    upper: Option<u64>,
    head: Option<u64>,
    version: BatchVersion,
) -> Cursor {
    let mut buffer = VecDeque::new();
    if let Some(offset) = head {
        buffer.push_back(RelocationBatch {
            version,
            address: crate::distributed::types::PhysicalValueAddress {
                partition: scan.partition,
                segment_generation: scan.generation,
                offset,
                len: 4096,
            },
            puts: Vec::new(),
        });
    }
    Cursor {
        next: None,
        scan,
        buffer,
        members: VecDeque::new(),
        start: Some(start),
        // Callers that only classify positions never cross the scan cut.
        above_cut: false,
        upper,
    }
}

#[test]
fn a_two_generation_cell_classifies_by_its_own_stream() {
    // One cell holding entries of generations 3 and 5 at the same offset 50.
    // Generation 3's target is 100 bytes, generation 5's is 40, so the two
    // entries must land on opposite sides.
    let targets = RelocationTargets::new(vec![(5, 40), (3, 100)]);
    let old = position(3, 50);
    let live = position(5, 50);
    assert!(
        targets.below(&old),
        "generation 3 at 50 is below its own 100-byte target"
    );
    assert!(
        !targets.below(&live),
        "generation 5 at 50 is above its own 40-byte target"
    );
    assert!(
        !targets.below(&position(3, 100)),
        "a target end is exclusive"
    );
    // A check that ignored the location would classify one of them wrongly:
    // against generation 3's larger target the live entry looks dead.
    assert!(!RelocationTargets::new(vec![(3, 100)]).below(&live));
    // Against generation 5's smaller target the old entry keeps its position.
    assert!(!RelocationTargets::new(vec![(5, 40)]).below(&old));
}

fn position(location_id: u32, offset: u64) -> VersionPosition {
    VersionPosition::from_parts(
        BatchVersion {
            epoch: 1,
            sequence: 1,
        },
        location_id,
        offset,
        4096,
        0,
        0,
    )
    .expect("valid test position")
}

#[test]
fn span_budget_takes_at_least_one_whole_file() {
    // A tenth of a 10-file span is one file: the minimum wins.
    let ends = span_budget_end(
        &[OwnerSpan {
            generation: 1,
            lo: 0,
            hi: 10 * FILE,
        }],
        FILE,
        10,
    );
    assert_eq!(ends.get(&1).copied(), Some(FILE));
}

#[test]
fn span_budget_consumes_the_oldest_generation_first() {
    let ends = span_budget_end(
        &[
            OwnerSpan {
                generation: 2,
                lo: 0,
                hi: 4 * FILE,
            },
            OwnerSpan {
                generation: 1,
                lo: 0,
                hi: 4 * FILE,
            },
        ],
        FILE,
        50,
    );
    // The budget is a share of all files (50 % of 8 = 4 files), spent in
    // generation order: the oldest generation takes all of it, so the newer one
    // keeps its start.
    assert_eq!(ends.get(&1).copied(), Some(4 * FILE));
    assert_eq!(ends.get(&2).copied(), Some(0));
    // The oldest generation holds fewer files than the budget (50 % of 6 = 3
    // files, 2 of them in generation 1): the newer generation gets the remainder.
    let ends = span_budget_end(
        &[
            OwnerSpan {
                generation: 2,
                lo: 0,
                hi: 4 * FILE,
            },
            OwnerSpan {
                generation: 1,
                lo: 0,
                hi: 2 * FILE,
            },
        ],
        FILE,
        50,
    );
    assert_eq!(ends.get(&1).copied(), Some(2 * FILE));
    assert_eq!(ends.get(&2).copied(), Some(FILE));
}

#[test]
fn span_budget_never_passes_a_stream_end() {
    let ends = span_budget_end(
        &[
            OwnerSpan {
                generation: 1,
                lo: 0,
                hi: 2 * FILE,
            },
            OwnerSpan {
                generation: 2,
                lo: 0,
                hi: 6 * FILE,
            },
        ],
        FILE,
        100,
    );
    assert_eq!(ends.get(&1).copied(), Some(2 * FILE));
    assert_eq!(ends.get(&2).copied(), Some(6 * FILE));
}

#[test]
fn stripe_range_rounds_down_to_whole_files_and_keeps_one_file() {
    assert_eq!(stripe_range(0, FILE), FILE, "zero stripe is one file");
    assert_eq!(
        stripe_range(FILE - 1, FILE),
        FILE,
        "a partial file is one whole file"
    );
    assert_eq!(
        stripe_range(3 * FILE + FILE / 2, FILE),
        3 * FILE,
        "a partial stripe rounds down to whole files"
    );
}

#[test]
fn stripe_plan_shares_one_stripe_over_owners_in_generation_order() {
    let spans = [
        StripeSpan {
            partition: 1,
            generation: 2,
            start: 0,
            target: 4 * FILE,
        },
        StripeSpan {
            partition: 1,
            generation: 1,
            start: 0,
            target: 2 * FILE,
        },
        StripeSpan {
            partition: 0,
            generation: 1,
            start: FILE,
            target: 3 * FILE,
        },
    ];
    let plan = stripe_plan(&spans, 3 * FILE);
    // The stripe is a total byte count: generation 1 partition 0 takes its
    // two remaining files first, then generation 1 partition 1 takes one.
    assert_eq!(
        plan,
        vec![(0, 1, 3 * FILE), (1, 1, FILE)],
        "one stripe moves at most 3 files across all owners"
    );
    let moved: u64 = plan
        .iter()
        .map(|&(partition, generation, end)| {
            let start = spans
                .iter()
                .find(|span| span.partition == partition && span.generation == generation)
                .map_or(0, |span| span.start);
            end - start
        })
        .sum();
    assert_eq!(
        moved,
        3 * FILE,
        "the stripe budget is shared, not per stream"
    );
}

#[test]
fn stripe_plan_never_passes_a_target_or_moves_an_exhausted_stream() {
    let spans = [
        StripeSpan {
            partition: 0,
            generation: 1,
            start: 2 * FILE,
            target: 2 * FILE,
        },
        StripeSpan {
            partition: 1,
            generation: 1,
            start: FILE,
            target: 2 * FILE,
        },
    ];
    let plan = stripe_plan(&spans, 4 * FILE);
    assert_eq!(
        plan,
        vec![(1, 1, 2 * FILE)],
        "an exhausted stream is skipped and a target is never passed"
    );
    assert!(stripe_plan(&spans[..1], 4 * FILE).is_empty());
}

#[test]
fn callback_starts_only_move_up() {
    let adopted = BTreeMap::from([((0, 1), 2 * FILE)]);
    let proposed = BTreeMap::from([((0, 1), FILE)]);
    let merged = merge_callback_starts(
        &adopted,
        &proposed,
        &[vec![1]],
        &[(0, 0)].into_iter().collect(),
        FILE,
    )
    .unwrap();
    assert_eq!(merged.get(&(0, 1)).copied(), Some(2 * FILE));
}

#[test]
fn callback_starts_reject_a_misaligned_or_unretained_stream() {
    let adopted = BTreeMap::new();
    let misaligned = BTreeMap::from([((0, 1), FILE + 1)]);
    assert!(
        merge_callback_starts(
            &adopted,
            &misaligned,
            &[vec![1]],
            &[(0, 0)].into_iter().collect(),
            FILE
        )
        .is_err()
    );
    let unretained = BTreeMap::from([((0, 2), FILE)]);
    assert!(
        merge_callback_starts(
            &adopted,
            &unretained,
            &[vec![1]],
            &[(0, 0)].into_iter().collect(),
            FILE
        )
        .is_err()
    );
}

/// A pass with no Stop and no record at or above the scan cut: native reaches
/// `EndOfWal` and leaves its terminal at zero, so the pass reclaims nothing.
/// The clean tail is the D23 rule for a sealed stream below a Stop, not a
/// fallback terminal (the extras branch restores it as D27).
///
/// Negative control (mutation run): drop the `no_stop` gate; this fixture
/// reports the clean tail `4 * FILE + 4096` and the pass reclaims four files.
#[test]
fn no_stop_and_nothing_above_the_cut_has_no_terminal() {
    let cursors = vec![cursor(
        scan(0, 0, 1, 0, 4 * FILE + 4096),
        0,
        None,
        None,
        BatchVersion {
            epoch: 1,
            sequence: 0,
        },
    )];
    let reports = stream_reports(&cursors, None, FILE, 100, 1).unwrap();
    assert_eq!(
        reports[0].terminal_position, 0,
        "no Stop and nothing at or above the cut: native stops at EndOfWal"
    );
    assert_eq!(reports[0].rounded_target, 0);
}

#[test]
fn a_stop_ends_the_stop_stream_and_bounds_the_others() {
    let stop_version = BatchVersion {
        epoch: 1,
        sequence: 7,
    };
    let cursors = vec![
        cursor(scan(0, 0, 1, 0, 8 * FILE), 0, None, None, stop_version),
        cursor(
            scan(1, 1, 1, 0, 8 * FILE),
            0,
            None,
            Some(5 * FILE),
            BatchVersion {
                epoch: 1,
                sequence: 9,
            },
        ),
    ];
    let reports =
        stream_reports(&cursors, Some((0, stop_version, 3 * FILE)), FILE, 100, 1).unwrap();
    // The Stop stream ends at the Stop batch; the other stream ends at its
    // first unconsumed head, which is after the Stop in logical order.
    assert_eq!(reports[0].terminal_position, 3 * FILE);
    assert_eq!(reports[0].rounded_target, 3 * FILE);
    assert_eq!(reports[1].terminal_position, 5 * FILE);
    assert_eq!(reports[1].rounded_target, 5 * FILE);
}

#[test]
fn a_partial_file_never_becomes_a_target() {
    let cursors = vec![cursor(
        scan(0, 0, 1, 0, 8 * FILE),
        0,
        None,
        None,
        BatchVersion {
            epoch: 1,
            sequence: 0,
        },
    )];
    // The scan stopped at a record at or above the cut below one whole file
    // past the origin: the terminal rounds to the start of the file, and the
    // pass has no whole file to reclaim.
    let mut cursors = cursors;
    cursors[0].upper = Some(FILE - 4096);
    cursors[0].above_cut = true;
    let reports = stream_reports(&cursors, None, FILE, 100, 1).unwrap();
    assert_eq!(reports[0].terminal_position, FILE - 4096);
    assert_eq!(reports[0].rounded_target, 0);
}

/// Native's scan test is `position.offset() >= upper_limit`: the batch AT the
/// cut is the first unprocessed one and stops the scan at its frame offset.
/// The hybrid scan stops at `version >= q` too (the cut is exclusive), so
/// exactly one unprocessed batch at `q`, with nothing above it, still gives
/// the pass a non-zero terminal.
///
/// Negative control (mutation run): a strict `version > q` scan reads that
/// batch as processed, finds nothing above it and leaves the terminal at zero.
#[test]
fn one_unprocessed_batch_at_the_cut_gives_the_pass_a_terminal() {
    let q = BatchVersion {
        epoch: 2,
        sequence: 40,
    };
    let below = BatchVersion {
        epoch: 2,
        sequence: 39,
    };
    assert!(at_or_above_cut(q, q), "the batch at the cut is unprocessed");
    assert!(
        !at_or_above_cut(below, q),
        "the last processed batch lies below the cut"
    );
    let offset = 3 * FILE + 4096;
    let at_cut = || {
        let mut stopped = cursor(scan(0, 0, 2, 0, 8 * FILE), 0, Some(offset), None, q);
        stopped.above_cut = true;
        stopped
    };
    let reports = stream_reports(&[at_cut()], None, FILE, 100, 2).unwrap();
    assert_eq!(
        reports[0].terminal_position, offset,
        "the batch at the cut is the terminal, as native's at-or-above test gives"
    );
    assert_eq!(reports[0].rounded_target, 3 * FILE);
    let mut reached_end = at_cut();
    reached_end.above_cut = false;
    reached_end.upper = Some(8 * FILE);
    let reports = stream_reports(&[reached_end], None, FILE, 100, 2).unwrap();
    assert_eq!(
        reports[0].terminal_position, 0,
        "without a batch at or above the cut the terminal stays zero"
    );
}

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 1, sequence }
}

#[test]
fn a_store_that_did_not_store_is_never_usable() {
    let q = version(10);
    for forced in [false, true] {
        for cut in [version(9), version(10), version(11)] {
            for promotion_cut in [version(9), version(10), version(11)] {
                assert!(
                    !usable_after_snapshot(false, forced, cut, promotion_cut, q),
                    "forced={forced} cut={cut:?} promotion={promotion_cut:?}"
                );
            }
        }
    }
}

#[test]
fn an_unforced_store_must_cover_the_scan_cut_itself() {
    let q = version(10);
    // `promotion_cut` is irrelevant on this branch: it is varied against the
    // answer to prove it.
    for promotion_cut in [version(0), version(10), version(99)] {
        assert!(!usable_after_snapshot(
            true,
            false,
            version(9),
            promotion_cut,
            q
        ));
        assert!(usable_after_snapshot(
            true,
            false,
            version(10),
            promotion_cut,
            q
        ));
        assert!(usable_after_snapshot(
            true,
            false,
            version(11),
            promotion_cut,
            q
        ));
    }
}

#[test]
fn a_forced_store_must_cover_the_scan_cut_at_both_cut_and_frontier() {
    let q = version(10);
    for cut in [version(9), version(10), version(11)] {
        for promotion_cut in [version(9), version(10), version(11)] {
            assert_eq!(
                usable_after_snapshot(true, true, cut, promotion_cut, q),
                cut >= q && promotion_cut >= q,
                "cut {cut:?}, promotion {promotion_cut:?}, q {q:?}"
            );
        }
    }
}

const SEALED: u64 = 1;
const SERVING: u64 = 2;

/// Report of the sealed stream of a two-generation fixture. `above_cut` marks
/// a scan that stopped at a record at or above the cut; `stop` names the
/// merged scan's first Stop. Either one turns off the no-stop gate, so a
/// sealed stream below it ends at its clean tail.
fn sealed_reports(
    end: u64,
    upper: Option<u64>,
    above_cut: bool,
    stop: Option<(usize, BatchVersion, u64)>,
    pct: u8,
) -> StreamReport {
    let mut sealed = cursor(scan(0, 0, SEALED, 0, end), 0, upper, None, version(0));
    sealed.above_cut = above_cut;
    let cursors = vec![
        sealed,
        cursor(scan(0, 0, SERVING, 0, FILE), 0, None, None, version(0)),
    ];
    stream_reports(&cursors, stop, FILE, pct, SERVING)
        .unwrap()
        .remove(0)
}

/// A sealed stream below the serving generation's Stop ends at its clean tail
/// (D23) and rounds up to the end of its last file. Bytes between the stream
/// end and that file end hold no frame.
#[test]
fn a_sealed_clean_tail_rounds_up_to_the_end_of_its_last_file() {
    // The Stop is in the serving stream, above every sealed byte.
    let stop = Some((1, version(7), FILE / 2));
    for (end, expected) in [
        (4 * FILE + 4096, 5 * FILE),
        (4 * FILE + 1, 5 * FILE),
        (5 * FILE - 1, 5 * FILE),
        (4 * FILE, 4 * FILE),
    ] {
        let report = sealed_reports(end, None, false, stop, 100);
        assert_eq!(report.rounded_target, expected, "stream end {end}");
        assert_eq!(report.rounded_target % FILE, 0, "aligned, stream end {end}");
        assert!(
            report.rounded_target >= end,
            "not below the end, stream end {end}"
        );
    }
}

#[test]
fn a_sealed_stream_the_scan_did_not_finish_rounds_down() {
    let report = sealed_reports(4 * FILE + 4096, Some(2 * FILE + 4096), true, None, 100);
    assert_eq!(report.processed_upper, 2 * FILE + 4096);
    assert_eq!(report.stream_end, 4 * FILE + 4096);
    assert_eq!(report.rounded_target, 2 * FILE);
}

#[test]
fn a_sealed_stream_with_a_stop_or_a_budget_cut_rounds_down() {
    let stopped = sealed_reports(
        8 * FILE,
        None,
        false,
        Some((0, version(7), 3 * FILE + 4096)),
        100,
    );
    assert_eq!(stopped.terminal_position, 3 * FILE + 4096);
    assert_eq!(stopped.rounded_target, 3 * FILE);
    // The Stop sits in the serving stream, so the sealed stream asks for its
    // clean tail and only the percentage budget cuts it.
    let budgeted = sealed_reports(
        10 * FILE + 4096,
        None,
        false,
        Some((1, version(7), FILE / 2)),
        10,
    );
    // 10 % of the 11 files and 4 KiB the owner holds is 1.1 files, rounded down
    // to one whole file.
    assert_eq!(
        budgeted.rounded_target, FILE,
        "a 10 % budget stops at one whole file"
    );
}

/// The serving stream's tail may still grow, so it is never rounded up even
/// when the pass has a terminal: its scan reached its end, the Stop lies in an
/// older stream and the budget covers the whole span.
#[test]
fn a_serving_stream_tail_is_never_rounded_up() {
    let end = 4 * FILE + 4096;
    // The older stream's span plus the serving span is a whole number of files,
    // so the rounded-down budget does not cut the serving stream.
    let cursors = vec![
        cursor(
            scan(0, 0, SEALED, 0, FILE - 4096),
            0,
            None,
            None,
            version(0),
        ),
        cursor(scan(0, 0, SERVING, 0, end), 0, None, None, version(0)),
    ];
    let stop = Some((0, version(7), FILE / 2));
    let reports = stream_reports(&cursors, stop, FILE, 100, SERVING).unwrap();
    assert_eq!(
        reports[0].terminal_position,
        FILE / 2,
        "premise: the Stop is the older stream's terminal"
    );
    let serving = &reports[1];
    assert_eq!(
        (
            serving.processed_upper,
            serving.stream_end,
            serving.terminal_position
        ),
        (end, end, end),
        "premise: the serving scan reached its end"
    );
    assert_eq!(serving.rounded_target, 4 * FILE);
}
