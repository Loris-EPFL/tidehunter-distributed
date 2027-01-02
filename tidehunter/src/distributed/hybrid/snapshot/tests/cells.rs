//! Cell layout, stored replay starts and the cadence's triggers.

use super::*;

/// `(shard count, has an L1 blob)` of the fixture's single cell.
fn cell_layout(table: &HybridTable) -> (usize, bool) {
    let shards = std::sync::atomic::AtomicUsize::new(0);
    let l1 = std::sync::atomic::AtomicBool::new(false);
    table.large_table().each_entry(|entry| {
        let levels = entry.levels();
        shards.fetch_max(levels.shards().len(), std::sync::atomic::Ordering::Relaxed);
        if levels.l1().is_some() {
            l1.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    });
    (
        shards.load(std::sync::atomic::Ordering::Relaxed),
        l1.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// The native opt-in `index_auto_shard_threshold` decides the shape of a promoted
/// cell, and the shape never changes what a key resolves to. The native
/// fragment is 4 KiB and one key costs about 66 index bytes, so a cell of 55
/// keys (about 3.6 KiB) fits one fragment as one blob but is above a 1 KiB
/// threshold. With auto-sharding disabled (`Some(usize::MAX)`, native's
/// spelling) the cell is one L1 blob (a larger one would abort the flusher at
/// the fragment size, which is why the fixture stops at 55); with `Some(1024)`
/// it flushes as shards. Both reload every position byte-exact,
/// and a second promotion (re-promotion, 15 more keys into the sharded cell)
/// keeps every earlier key.
///
/// Negative control (production mutation): `HybridIndexConfig::to_native_config`
/// or `from_native` passes `None` instead of the threshold: the `Some` arm finds
/// no shards and fails at "first promotion must produce shards".
#[test]
fn the_native_shard_threshold_controls_the_promoted_cell_and_no_key_is_lost() {
    let offset = |seed: u64| 1000 + seed * 64;
    for threshold in [Some(usize::MAX), Some(1024usize)] {
        let mut fixture = Fixture::with_config(
            "hybrid-snapshot-shard-option",
            HybridIndexConfig {
                snapshot_unload_threshold: 0,
                frag_size: 4096,
                wal_file_size: 4096,
                l0_max_entries: Some(8),
                index_auto_shard_threshold: threshold,
                ..HybridIndexConfig::for_tests()
            },
        );
        let assert_every_key = |fixture: &Fixture, upto: u64, step: &str| {
            for seed in 1..=upto {
                let found = fixture
                    .indexed_key(seed as u8)
                    .unwrap_or_else(|| panic!("{threshold:?} {step}: key {seed} lost"));
                assert_eq!(
                    found.batch(),
                    version(seed),
                    "{threshold:?} {step}: key {seed}"
                );
                assert_eq!(
                    found.offset(),
                    offset(seed) + MEMBER_FRAME_SHIFT,
                    "{threshold:?} {step}: key {seed}"
                );
            }
        };

        for seed in 1..=40u64 {
            fixture.put_key(seed, seed as u8, offset(seed));
        }
        fixture.advance(41);
        let first = rebuild_control_region(
            &fixture.table,
            Some((version(41), version(41))),
            &[],
            &[],
            |_| Ok(true),
        )
        .expect("first promotion");
        assert!(first.stored, "{threshold:?}: the pass stores a region");
        let (shards, l1) = cell_layout(&fixture.table);
        match threshold {
            Some(usize::MAX) => assert!(
                l1 && shards == 0,
                "Some(usize::MAX): one L1 blob, got {shards} shards"
            ),
            None => panic!("the loop uses explicit thresholds only"),
            Some(_) => assert!(
                shards > 1,
                "first promotion must produce shards, got {shards}"
            ),
        }
        assert_every_key(&fixture, 40, "after the first promotion");
        fixture.reopen();
        assert_eq!(
            cell_layout(&fixture.table).0,
            shards,
            "{threshold:?}: reopen keeps the layout"
        );
        assert_every_key(&fixture, 40, "after the first reopen");

        for seed in 41..=55u64 {
            fixture.put_key(seed, seed as u8, offset(seed));
        }
        fixture.advance(56);
        rebuild_control_region(
            &fixture.table,
            Some((version(56), version(56))),
            &[],
            &[],
            |_| Ok(true),
        )
        .expect("re-promotion");
        let (reshards, _) = cell_layout(&fixture.table);
        match threshold {
            None => assert_eq!(reshards, 0, "None never shards"),
            Some(_) => assert!(
                reshards >= shards,
                "re-promotion lost shards: {reshards} < {shards}"
            ),
        }
        assert_every_key(&fixture, 55, "after the re-promotion");
        fixture.reopen();
        assert_every_key(&fixture, 55, "after the second reopen");
    }
}

/// The cadence baseline is the summed `replay_from` of the serving rows in the
/// stored region, in the same owner-offset unit as the summed stream tails.
/// A new generation has no matching stored rows and starts at 0; padded owner
/// offsets drive the byte trigger even when value bytes are tiny.
#[test]
fn stored_replay_from_matches_the_serving_rows_and_starts_a_new_generation_at_zero() {
    let fixture = Fixture::eager("hybrid-snapshot-replay-unit");
    let allocation = fixture.table.allocation();
    for stream in 0..2u32 {
        allocation.publish_partition(stream, stream);
        allocation.publish_generation(stream, 1);
        allocation.publish_tail(stream, 10_000);
        allocation.publish_front(stream, Some(2048));
    }
    fixture.put(3);
    fixture.advance(4);
    let pass =
        rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("cadence pass");
    assert!(pass.stored, "the first store writes a region");
    assert_eq!(
        pass.replay_from, 4096,
        "two serving streams replay from 2048 each"
    );
    let stored_sum: u64 = fixture
        .table
        .stored_fronts()
        .iter()
        .filter(|row| row.generation == 1)
        .map(|row| row.replay_from)
        .sum();
    assert_eq!(
        pass.replay_from, stored_sum,
        "the baseline must equal the stored serving rows' replay_from sum"
    );
    assert_eq!(
        fixture.table.owner_stream_tail_bytes(),
        20_000,
        "the current position is the same summed owner-tail unit"
    );
    assert!(
        fixture.table.index_value_bytes() < 4096,
        "the value-byte counter is a different unit: {}",
        fixture.table.index_value_bytes()
    );
    assert!(
        snapshot_due(
            fixture.table.owner_stream_tail_bytes(),
            pass.replay_from,
            4096
        ),
        "padded owner offsets must trigger the cadence even with tiny value bytes"
    );

    let cuts = CutSources::new(2);
    let next = HybridTable::open(
        fixture.dir.path(),
        fixture.shape.clone(),
        &fixture.config,
        cuts,
        Metrics::new(),
        &[0, 1],
    )
    .expect("reopen at the next generation");
    let allocation = next.allocation();
    for stream in 0..2u32 {
        allocation.publish_partition(stream, stream);
        allocation.publish_generation(stream, 2);
        allocation.publish_tail(stream, 100);
        allocation.publish_front(stream, Some(50));
    }
    assert_eq!(
        next.owner_stream_tail_bytes(),
        200,
        "the new generation's tails start near zero"
    );
    assert_eq!(
        stored_serving_replay_from(&next),
        0,
        "an older generation's rows do not supply the new generation's replay_from"
    );
    assert!(
        !snapshot_due(next.owner_stream_tail_bytes(), 0, 4096),
        "a fresh generation with small tails does not trigger a pass"
    );
}

/// A reopen seeds the value-byte counter at the old cell maximum, but the new
/// generation's owner streams start at zero tails. The cadence reads the tail
/// sum, so the seed cannot make every check run a pass.
#[test]
fn reopened_value_byte_seed_does_not_trigger_the_cadence() {
    let fixture = Fixture::eager("hybrid-snapshot-reopen-seed");
    fixture.cuts.add_bytes(1 << 20);
    fixture.put(3);
    fixture.advance(4);
    let pass =
        rebuild_control_region(&fixture.table, None, &[], &[], |_| Ok(true)).expect("first store");
    assert!(pass.stored, "the first store writes a region");
    assert!(
        fixture.table.index_value_bytes() > 4096,
        "premise: the stored cell bytes seeded the value counter: {}",
        fixture.table.index_value_bytes()
    );
    let cuts = CutSources::new(2);
    let next = HybridTable::open(
        fixture.dir.path(),
        fixture.shape.clone(),
        &fixture.config,
        cuts,
        Metrics::new(),
        &[0, 1],
    )
    .expect("reopen");
    assert!(
        next.index_value_bytes() > 4096,
        "premise: the reopened value-byte counter still carries the seed: {}",
        next.index_value_bytes()
    );
    assert_eq!(
        next.owner_stream_tail_bytes(),
        0,
        "the new generation starts with empty owner tails"
    );
    assert!(
        !snapshot_due(next.owner_stream_tail_bytes(), 0, 4096),
        "the seeded value-byte counter must not drive the cadence"
    );
}

/// Native `relocation/mod.rs:78-93` and `db.rs:801-824`: while relocation
/// runs, the byte trigger is off and only the timed root runs, because the
/// pass's own copies advance the tails.
#[test]
fn relocation_turns_off_only_the_byte_trigger() {
    assert!(
        !snapshot_pass_due(false, true, 10_000, 0, 4096),
        "a relocating pass must not run the byte-triggered snapshot"
    );
    assert!(
        snapshot_pass_due(true, true, 0, 0, 4096),
        "the timed root still runs while relocation is active"
    );
    assert!(
        snapshot_pass_due(false, false, 8192, 0, 4096),
        "without relocation the byte trigger runs past the window"
    );
    assert!(
        !snapshot_pass_due(false, false, 4096, 0, 4096),
        "the window is exclusive, as native's comparison"
    );
}
