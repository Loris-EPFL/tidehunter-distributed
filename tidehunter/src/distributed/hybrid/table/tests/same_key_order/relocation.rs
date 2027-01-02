//! Late writes against a relocation's re-points and drops.

use super::*;

#[test]
fn a_relocation_move_never_replaces_a_held_or_newer_write() {
    for flushed in [false, true] {
        // A newer write applied before the move: the compare-and-set misses.
        let case = Relocated::new(flushed);
        case.fixture.put(3, 0);
        case.apply(false);
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));
        case.fixture.put(2, 0);
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));

        // A newer write applied after the move appends above the copy.
        let case = Relocated::new(flushed);
        case.apply(false);
        assert_eq!(case.live_address(), case.moved().offset());
        case.fixture.put(3, 0);
        case.fixture.put(2, 0);
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));
        case.fixture.applied(4);
        case.fixture.flush();
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));

        // Only the held write follows the move: it wins over the copy.
        let case = Relocated::new(flushed);
        case.apply(false);
        case.fixture.put(2, 0);
        assert_eq!(case.live_address(), member_address(batch_offset(2, 0)));
        case.fixture.applied(3);
        case.fixture.flush();
        assert_eq!(case.live_address(), member_address(batch_offset(2, 0)));
    }
}

#[test]
fn writes_between_the_relocation_read_and_the_re_point_are_not_replaced() {
    for flushed in [false, true] {
        for drop_entries in [false, true] {
            for newer_too in [false, true] {
                let case = format!("flushed {flushed}, drop {drop_entries}, newer too {newer_too}");
                let mut relocated = Relocated::new(flushed);
                relocated.apply_after(drop_entries, |fixture| {
                    if newer_too {
                        fixture.put(3, 0);
                    }
                    fixture.put(2, 0);
                });
                let latest = if newer_too { 3 } else { 2 };
                assert_eq!(relocated.fixture.live(0), Some((latest, 0)), "{case}");
                relocated.fixture.applied(latest + 1);
                relocated.fixture.flush();
                relocated.fixture.reopen();
                assert_eq!(
                    relocated.fixture.live(0),
                    Some((latest, 0)),
                    "{case}: reopened"
                );
            }
        }
    }
}

/// What runs between the relocation's read of a cell and its re-point.
#[derive(Clone, Copy, Debug)]
enum Between {
    Flush,
    Overwrite,
    CheckpointThenOverwrite,
}

/// Relocation holds no latch between its view and its re-point, so flushes run
/// there and move the entries into L0, L1 or shards. The re-point still finds
/// the copied entry and leaves a newer write alone; a checkpoint that reads the
/// copied version reads it at its copy, as native's re-points it.
#[test]
fn flushes_between_the_relocation_view_and_the_re_point_keep_it_exact() {
    for (l0_max_entries, shard_threshold) in [(None, None), (Some(8), None), (Some(8), Some(1600))]
    {
        for between in [
            Between::Flush,
            Between::Overwrite,
            Between::CheckpointThenOverwrite,
        ] {
            let case =
                format!("l0 max {l0_max_entries:?}, shards {shard_threshold:?}, {between:?}");
            let mut fixture = Order::new(
                "hybrid-same-key-unlatched-relocation",
                Layout {
                    keys: 64,
                    mutexes: 1,
                    value_cache: 0,
                    reduced: false,
                    unloaded_iterator: false,
                    disable_unload: false,
                },
                HybridIndexConfig {
                    l0_max_entries,
                    index_auto_shard_threshold: shard_threshold,
                    ..small_config()
                },
            );
            let baseline: Vec<_> = (0..64).map(|key| (key, false)).collect();
            fixture.publish(1, &baseline);
            fixture.applied(2);
            let cell = fixture.cell(0);
            fixture
                .table
                .relocation_view(fixture.ks, &cell, version(2))
                .expect("relocation view");
            let original = fixture.position(0, version(2));
            let moved = original
                .moved_to(0, 15_000, original.len())
                .expect("valid moved position");

            let checkpoint = matches!(between, Between::CheckpointThenOverwrite)
                .then(|| fixture.table.pin_checkpoint());
            if !matches!(between, Between::Flush) {
                fixture.put(3, 0);
                fixture.applied(4);
            }
            fixture.flush();
            let levels = fixture.levels(0);
            match (l0_max_entries, shard_threshold) {
                (_, Some(_)) => assert!(levels.is_sharded(), "{case}: {levels:?}"),
                (Some(_), None) => assert!(levels.l1().is_some(), "{case}: {levels:?}"),
                (None, None) => assert!(levels.l0().is_some(), "{case}: {levels:?}"),
            }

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

            let check = |fixture: &Order, stage: &str| match between {
                Between::Flush => assert_eq!(
                    fixture.position(0, fixture.table.live_cut()).offset(),
                    moved.offset(),
                    "{case}, {stage}: the copy is indexed"
                ),
                Between::Overwrite | Between::CheckpointThenOverwrite => assert_eq!(
                    fixture.live(0),
                    Some((3, 0)),
                    "{case}, {stage}: the newer write stays"
                ),
            };
            check(&fixture, "re-pointed");
            if let Some((cut, latch)) = checkpoint {
                assert_eq!(
                    fixture.position(0, cut).offset(),
                    moved.offset(),
                    "{case}: the checkpoint reads the copy of its version"
                );
                drop(latch);
            }
            fixture.flush();
            fixture.reopen();
            check(&fixture, "reopened");
        }
    }
}

#[test]
fn a_relocation_filter_drop_never_removes_a_held_or_newer_write() {
    for flushed in [false, true] {
        // The newer write is the latest, above the span: the key stays.
        let case = Relocated::new(flushed);
        case.fixture.put(3, 0);
        case.apply(true);
        assert_eq!(case.fixture.live(0), Some((3, 0)), "flushed {flushed}");
        case.fixture.put(2, 0);
        assert_eq!(case.fixture.live(0), Some((3, 0)), "flushed {flushed}");

        // Only the held write follows the drop: it was not dropped with v1.
        for flush_tombstone in [false, true] {
            let case = Relocated::new(flushed);
            case.apply(true);
            assert_eq!(case.fixture.live(0), None, "flushed {flushed}");
            if flush_tombstone {
                case.fixture.flush();
            }
            case.fixture.put(2, 0);
            assert_eq!(
                case.fixture.live(0),
                Some((2, 0)),
                "flushed {flushed}, tombstone flushed {flush_tombstone}"
            );
        }

        // A newer write and then the held one after the drop.
        let case = Relocated::new(flushed);
        case.apply(true);
        case.fixture.put(3, 0);
        case.fixture.put(2, 0);
        assert_eq!(case.fixture.live(0), Some((3, 0)), "flushed {flushed}");
    }
}
