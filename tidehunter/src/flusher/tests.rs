use super::*;
use crate::config::Config;
use crate::index::index_format::IndexFormat;
use crate::key_shape::{KeyShape, KeySpace, KeySpaceConfig, KeyType};
use crate::wal::WalRandomRead;
use crate::wal::position::{IndexCut, LastProcessed, WalPosition};
use crate::wal::tracker::SharedLastProcessed;
use minibytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::io;

/// In-memory `Loader` that records each `flush` call's table length
/// and stores the flushed table in `blobs` keyed by position offset,
/// so a subsequent `load` returns the same content (matching the
/// real WAL round-trip semantically, without serialization).
struct RecordingLoader {
    flushes: Mutex<Vec<usize>>, // entry count of each flushed table, in order
    blobs: Mutex<HashMap<u64, IndexTable>>,
    next_offset: Mutex<u64>,
    min_wal: Mutex<u64>,
}

impl RecordingLoader {
    fn new() -> Self {
        Self {
            flushes: Mutex::new(Vec::new()),
            blobs: Mutex::new(HashMap::new()),
            next_offset: Mutex::new(1000),
            min_wal: Mutex::new(0),
        }
    }

    /// Simulates a reclaimed WAL prefix: positions below this offset refer
    /// to WAL frames that relocation already dropped.
    fn set_min_wal_position(&self, position: u64) {
        *self.min_wal.lock() = position;
    }

    fn flush_count(&self) -> usize {
        self.flushes.lock().len()
    }

    fn flush_sizes(&self) -> Vec<usize> {
        self.flushes.lock().clone()
    }

    /// Pre-seeds the loader with a blob at the given position so
    /// re-sharding tests can simulate "this shard already exists on disk".
    fn seed(&self, pos: WalPosition, table: IndexTable) {
        self.blobs.lock().insert(pos.offset(), table);
    }
}

impl Loader for RecordingLoader {
    type Position = WalPosition;
    type Error = io::Error;

    fn load(
        &self,
        _ks: &crate::key_shape::KeySpaceDesc,
        position: WalPosition, // index WAL position, not a value position
    ) -> Result<IndexTable, Self::Error> {
        Ok(self
            .blobs
            .lock()
            .get(&position.offset())
            .cloned()
            .unwrap_or_default())
    }

    fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, Self::Error> {
        unreachable!("RecordingLoader does not serve index reads")
    }

    fn flush_supported(&self) -> bool {
        true
    }

    fn flush(&self, _ks: KeySpace, data: &IndexTable) -> Result<WalPosition, Self::Error> {
        self.flushes.lock().push(data.len());
        let mut off = self.next_offset.lock();
        let pos = WalPosition::new(*off, 64);
        *off += 4096;
        self.blobs.lock().insert(pos.offset(), data.clone());
        Ok(pos)
    }

    fn last_processed(&self) -> LastProcessed {
        // The seeded/flushed entries represent already-processed data being
        // flushed, so report a frontier above every seeded offset (it is
        // strictly less than `current`). This keeps the flusher's
        // `retain_processed` filter a no-op for these tests; with
        // `none()` (= 0) every entry would count as unprocessed and the
        // whole blob would be dropped.
        LastProcessed::new(u64::MAX / 2)
    }

    fn current(&self) -> LastProcessed {
        // Strictly greater than any seeded/flushed offset so the
        // tombstone-placeholder position in write_sharded_promote
        // satisfies merge_dirty's "must be increasing" assertion.
        LastProcessed::new(u64::MAX / 2)
    }

    fn min_position(&self) -> LastProcessed {
        LastProcessed::new(*self.min_wal.lock())
    }

    fn current_position(&self) -> WalPosition {
        WalPosition::new(u64::MAX / 2, 1)
    }

    fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
        cut.byte_position()
    }
}

fn make_ctx(auto_sharding: bool, frag_size: u64) -> KsContext {
    let mut config = Config::small();
    config.frag_size = frag_size;
    config.l0_max_entries = Some(64);
    if !auto_sharding {
        config.disable_index_auto_sharding();
    }
    let shape =
        KeyShape::new_single_config(8, 1, KeyType::uniform(8), KeySpaceConfig::default());
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id).clone();
    KsContext::new(
        Arc::new(config),
        ks,
        Metrics::new(),
        SharedLastProcessed::default(),
    )
}

fn build_table(n: usize) -> IndexTable {
    let mut t = IndexTable::default();
    for i in 0..n as u64 {
        let key = (i + 1).to_be_bytes().to_vec(); // 8-byte BE, all unique
        t.insert(Bytes::from(key), WalPosition::test_value(i + 1));
    }
    t
}

fn flush_command(ks: KeySpace, dirty: IndexTable, current: IndexLevels) -> IndexFlushCommand {
    IndexFlushCommand::new(
        ks,
        CellId::Integer(0),
        FlushKind::Flush {
            dirty: Arc::new(dirty),
            current_levels: current,
            loaded: true,
            relocate_positions: HashSet::new(),
            cut: (),
        },
    )
}

/// Like `flush_command` but with the given positions flagged for
/// post-flush relocation. Used by the dirty-sharded-relocate tests.
fn flush_command_with_relocation(
    ks: KeySpace,
    dirty: IndexTable,
    current: IndexLevels,
    relocate_positions: impl IntoIterator<Item = WalPosition>,
) -> IndexFlushCommand {
    IndexFlushCommand::new(
        ks,
        CellId::Integer(0),
        FlushKind::Flush {
            dirty: Arc::new(dirty),
            current_levels: current,
            loaded: true,
            relocate_positions: relocate_positions.into_iter().collect(),
            cut: (),
        },
    )
}

fn serialized_size(ks: &crate::key_shape::KeySpaceDesc, t: &IndexTable) -> usize {
    ks.index_format().serialize_index(t, ks).len()
}

#[test]
fn empty_flush_over_l1_writes_no_l0() {
    // Nothing to flush above an L1 blob: no L0 blob is written and the
    // cell keeps its `[INVALID, L1]` shape.
    let ctx = make_ctx(false, 1024 * 1024);
    let loader = RecordingLoader::new();
    let l1_pos = WalPosition::new(500, 64);
    loader.seed(l1_pos, build_dirty(&[(1, Some(1)), (2, Some(2))]));
    let cmd = flush_command(
        ctx.id(),
        IndexTable::default(),
        IndexLevels::promoted(l1_pos),
    );

    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert_eq!(new_levels.l0(), None);
    assert_eq!(new_levels.l1(), Some(l1_pos));
    assert_eq!(loader.flush_count(), 0);
}

#[test]
fn sharded_relocation_flush_with_nothing_in_l0_writes_no_l0() {
    // Nothing dirty and no L0 blob: the flush rewrites only the shard
    // holding the re-pointed key and leaves the cell without an L0 slot
    // instead of writing an empty blob above the shards.
    let ctx = make_ctx(true, 1024 * 1024);
    let (loader, positions, new_levels) = sharded_relocation_flush(
        &ctx,
        &[],
        relocation_updates(LastProcessed::new(5_000), &[(250, 10_250)]),
    );

    assert!(new_levels.is_sharded());
    assert_eq!(new_levels.l0(), None, "no blob for an empty L0");
    assert_eq!(
        new_levels.shards().get(&shard_key(1)).unwrap().position,
        positions[0]
    );
    let b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert!(index_entries(&loader, b.position).contains(&(250, 10_250)));
    // Only the rewritten shard.
    assert_eq!(loader.flush_count(), 1);
    assert_eq!(
        ctx.metrics
            .l1_shards_total
            .with_label_values(&[ctx.name()])
            .get(),
        1,
        "one shard blob written"
    );
}

#[test]
fn sharded_relocation_flush_with_nothing_to_do_writes_nothing() {
    // Nothing dirty, no L0 blob, and every update at or past the
    // frontier: no blob is written and the levels are unchanged.
    let ctx = make_ctx(true, 1024 * 1024);
    let (loader, positions, new_levels) = sharded_relocation_flush(
        &ctx,
        &[],
        relocation_updates(LastProcessed::new(5), &[(10, 10_010)]),
    );

    assert_eq!(new_levels.l0(), None);
    assert_eq!(
        new_levels.shards().get(&shard_key(1)).unwrap().position,
        positions[0]
    );
    assert_eq!(
        new_levels.shards().get(&shard_key(200)).unwrap().position,
        positions[1]
    );
    assert_eq!(loader.flush_count(), 0);
}

#[test]
fn auto_sharding_off_writes_single_l1_even_when_huge() {
    let ctx = make_ctx(false, 4096);
    let loader = RecordingLoader::new();
    // Far above l0_max_entries=64 and the synthetic 2 KiB threshold a
    // 4 KiB frag_size would imply — but auto_sharding is off, so the
    // flusher must keep today's single-blob shape.
    let dirty = build_table(1000);
    let cmd = flush_command(ctx.id(), dirty, IndexLevels::new());
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    assert!(!new_levels.is_sharded());
    assert_eq!(new_levels.l0(), None);
    assert!(new_levels.l1().is_some(), "expected promoted [INVALID, L1]");
    assert_eq!(loader.flush_count(), 1);
}

#[test]
fn auto_sharding_on_small_l1_stays_unsharded() {
    // L1 fits in one fragment → no split, identical to the
    // auto_sharding=false shape.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let dirty = build_table(200);
    let cmd = flush_command(ctx.id(), dirty, IndexLevels::new());
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    assert!(!new_levels.is_sharded());
    assert!(new_levels.l1().is_some());
    assert_eq!(loader.flush_count(), 1);
}

#[test]
fn auto_sharding_on_large_l1_splits_into_multiple_shards() {
    // Tiny frag_size forces the split threshold below the serialized
    // size of the merged_l0, so the flusher must shard.
    let ctx = make_ctx(true, 4096);
    let loader = RecordingLoader::new();
    let dirty = build_table(1000);
    // Sanity: serialized size > the shard-split budget.
    assert!(
        serialized_size(&ctx.ks_config, &dirty) > ctx.config.auto_shard_threshold(),
        "serialized L1 must exceed the shard-split budget"
    );

    let cmd = flush_command(ctx.id(), dirty, IndexLevels::new());
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    assert!(new_levels.is_sharded(), "expected sharded IndexLevels");
    assert_eq!(
        new_levels.l1(),
        None,
        "L1 slot must be vacated when sharded"
    );
    assert!(new_levels.shards().len() > 1, "expected at least 2 shards");
    // Flush count matches the shard count exactly — one WAL blob per
    // shard, no extra writes.
    assert_eq!(loader.flush_count(), new_levels.shards().len());
    // Flushed entry counts add up to the original L1 size.
    assert_eq!(loader.flush_sizes().iter().sum::<usize>(), 1000);

    // Shards are disjoint and totally cover the input keyset.
    let shards: Vec<(&Vec<u8>, &IndexShard)> = new_levels.shards().iter().collect();
    let mut prev_max: Option<&[u8]> = None;
    for (min_key, shard) in &shards {
        assert!(min_key.as_slice() <= shard.max_key.as_slice());
        if let Some(prev) = prev_max {
            assert!(prev < min_key.as_slice(), "shards must be disjoint");
        }
        prev_max = Some(shard.max_key.as_slice());
    }
    assert_eq!(shards.first().unwrap().0, &1_u64.to_be_bytes().to_vec());
    assert_eq!(
        shards.last().unwrap().1.max_key,
        1000_u64.to_be_bytes().to_vec(),
    );

    // Re-run split_recursive directly to confirm every shard fits
    // the budget — the on-disk shape the WAL layer accepts.
    let threshold = ctx.config.auto_shard_threshold();
    let entries: Vec<(Bytes, WalPosition)> = build_table(1000).iter().collect();
    let mut shard_tables: Vec<(Vec<u8>, Vec<u8>, IndexTable)> = Vec::new();
    split_recursive(&entries, &ctx.ks_config, threshold, &mut shard_tables);
    for (_, _, t) in &shard_tables {
        assert!(serialized_size(&ctx.ks_config, t) <= threshold);
    }
    assert_eq!(shard_tables.len(), new_levels.shards().len());
}

#[test]
fn split_recursive_singleton_when_one_entry_still_too_big() {
    // Defensive: with size_limit=0 every shard is "too big", but
    // split_recursive bottoms out at len=1 instead of recursing forever.
    let ctx = make_ctx(true, 1024 * 1024);
    let entries: Vec<(Bytes, WalPosition)> = build_table(4).iter().collect();
    let mut out: Vec<(Vec<u8>, Vec<u8>, IndexTable)> = Vec::new();
    split_recursive(&entries, &ctx.ks_config, 0, &mut out);
    assert_eq!(out.len(), 4, "len=1 shards must be accepted defensively");
    for (min_key, max_key, _) in &out {
        assert_eq!(min_key, max_key, "single-entry shard has min==max");
    }
}

// ----- Re-sharding (incremental sharded promote) -----

/// Seeds the loader with a sharded cell whose shards cover the given
/// inclusive `(min, max)` u64 ranges.
fn seed_sharded_cell(
    loader: &RecordingLoader,
    ranges: &[(u64, u64)],
) -> (IndexLevels, Vec<WalPosition>) {
    let mut shards: BTreeMap<Vec<u8>, IndexShard> = BTreeMap::new();
    let mut positions = Vec::new();
    let mut next_seed_offset: u64 = 500;
    for (min, max) in ranges {
        let mut table = IndexTable::default();
        for k in *min..=*max {
            table.insert(
                Bytes::from(k.to_be_bytes().to_vec()),
                WalPosition::test_value(k.max(1)),
            );
        }
        let pos = WalPosition::new(next_seed_offset, 64);
        next_seed_offset += 4096;
        loader.seed(pos, table);
        positions.push(pos);
        shards.insert(
            min.to_be_bytes().to_vec(),
            IndexShard::new(pos, max.to_be_bytes().to_vec()),
        );
    }
    (IndexLevels::sharded(shards), positions)
}

/// Builds an `IndexTable` from an iterator of `(key, Option<pos>)`.
/// `None` means tombstone (remove with a placeholder offset). Used to
/// construct the dirty L0 overlay for re-sharding tests.
fn relocation_updates(frontier: LastProcessed, entries: &[(u64, u64)]) -> RelocationUpdates {
    let mut updates = RelocationUpdates::new(frontier);
    for (k, pos) in entries {
        updates.add(
            Bytes::from(k.to_be_bytes().to_vec()),
            WalPosition::test_value(*pos),
        );
    }
    updates
}

/// Runs a relocation flush over the two-shard cell A [1, 100], B [200, 300]
/// (position == key), with `dirty` as the overlay and `updates` routed by
/// the flusher. Returns the loader, the seeded shard positions and the
/// resulting levels.
fn sharded_relocation_flush(
    ctx: &KsContext,
    dirty: &[(u64, Option<u64>)],
    updates: RelocationUpdates,
) -> (RecordingLoader, Vec<WalPosition>, IndexLevels) {
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 100), (200, 300)]);
    let cmd = flush_command(ctx.id(), build_dirty(dirty), current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, ctx, RelocationFlush::Updates(updates)).unwrap();
    (loader, positions, new_levels)
}

fn build_dirty(entries: &[(u64, Option<u64>)]) -> IndexTable {
    let mut t = IndexTable::default();
    for (k, p) in entries {
        let key = Bytes::from(k.to_be_bytes().to_vec());
        match p {
            Some(pos) => {
                t.insert(key, WalPosition::test_value(*pos));
            }
            None => {
                t.remove(key, WalPosition::test_value(u64::MAX / 4));
            }
        }
    }
    t
}

fn shard_key(k: u64) -> Vec<u8> {
    k.to_be_bytes().to_vec()
}

/// Reads the new shard at `min_key` from the loader's blob store and
/// returns its sorted entries as `(key_u64, pos_u64)` for assertion.
fn shard_entries(loader: &RecordingLoader, pos: WalPosition) -> Vec<u64> {
    let blob = loader.blobs.lock().get(&pos.offset()).cloned().unwrap();
    blob.iter()
        .map(|(k, _)| {
            let bytes: [u8; 8] = k.as_ref().try_into().unwrap();
            u64::from_be_bytes(bytes)
        })
        .collect()
}

fn index_entries(loader: &RecordingLoader, pos: WalPosition) -> Vec<(u64, u64)> {
    let blob = loader.blobs.lock().get(&pos.offset()).cloned().unwrap();
    blob.iter()
        .map(|(k, position)| {
            let bytes: [u8; 8] = k.as_ref().try_into().unwrap();
            (u64::from_be_bytes(bytes), position.offset())
        })
        .collect()
}

#[test]
fn case_b_untouched_shards_keep_their_position() {
    // Two shards. Dirty L0 hits only the first shard's range.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 100), (200, 300)]);

    // 65 dirty overwrites in shard A's existing [1, 100] range; >
    // l0_max_entries=64 so the flusher promotes via re-sharding.
    let dirty_entries: Vec<(u64, Option<u64>)> =
        (1..=65u64).map(|k| (k, Some(k + 10_000))).collect();
    let dirty = build_dirty(&dirty_entries);

    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(new_levels.is_sharded(), "still sharded after re-sharding");
    assert_eq!(new_levels.shards().len(), 2, "two shards expected");

    // Shard B (200..=300) is untouched: its btree key and position
    // should still match what we seeded.
    let new_b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert_eq!(new_b.position, positions[1]);
    assert_eq!(new_b.max_key, shard_key(300));

    // Shard A was rewritten; min/max bounds unchanged.
    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    assert_ne!(new_a.position, positions[0]);
    assert_eq!(new_a.max_key, shard_key(100));

    // Exactly one shard rewritten → one flush.
    assert_eq!(loader.flush_count(), 1);
}

#[test]
fn case_b_tombstones_drop_keys_from_shard() {
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, _) = seed_sharded_cell(&loader, &[(1, 5), (100, 200)]);

    // 65 dirty entries to trigger promote: 2 tombstones in shard A
    // (keys 2 and 4) plus 63 inserts in shard B (101..=163, already
    // present in B — overwritten with newer offsets).
    let mut dirty_entries: Vec<(u64, Option<u64>)> = vec![(2, None), (4, None)];
    for k in 101..=163u64 {
        dirty_entries.push((k, Some(k + 50_000)));
    }
    let dirty = build_dirty(&dirty_entries);

    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    assert!(new_levels.is_sharded());
    assert_eq!(new_levels.shards().len(), 2);

    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let a_keys = shard_entries(&loader, new_a.position);
    assert_eq!(a_keys, vec![1, 3, 5], "tombstones removed keys 2 and 4");
    assert_eq!(new_a.max_key, shard_key(5));

    let new_b = new_levels.shards().get(&shard_key(100)).unwrap();
    let b_keys = shard_entries(&loader, new_b.position);
    assert_eq!(b_keys.first(), Some(&100));
    assert_eq!(b_keys.last(), Some(&200));
}

/// Serializes `table` with the key space's index format, rewrites the
/// length word of every tombstone (offset `u64::MAX`) to `len_word`, and
/// deserializes the result: a blob as builds between `de06024` and
/// `1866101` wrote tombstones.
fn with_sentinel_offset_tombstones(
    ks: &crate::key_shape::KeySpaceDesc,
    table: &IndexTable,
    len_word: u32,
) -> IndexTable {
    let mut bytes = ks.index_format().serialize_index(table, ks).to_vec();
    let mut found = 0;
    let mut i = 0;
    while i + WalPosition::LENGTH <= bytes.len() {
        if bytes[i..i + 8] == u64::MAX.to_be_bytes() {
            bytes[i + 8..i + WalPosition::LENGTH].copy_from_slice(&len_word.to_be_bytes());
            found += 1;
            i += WalPosition::LENGTH;
        } else {
            i += 1;
        }
    }
    assert!(found > 0, "the blob holds a tombstone");
    ks.index_format().deserialize_index(ks, Bytes::from(bytes))
}

/// A shard left holding only sentinel-offset tombstones after its real
/// keys are deleted is dropped, like a shard whose keys are all gone.
#[test]
fn case_b_shard_with_only_sentinel_offset_tombstones_left_is_dropped() {
    for len_word in [0, 0x3FFF_FFFF] {
        let ctx = make_ctx(true, 1024 * 1024);
        let loader = RecordingLoader::new();
        let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 4), (100, 200)]);
        let mut shard_a = build_table(3);
        shard_a.remove(
            Bytes::from(4u64.to_be_bytes().to_vec()),
            WalPosition::test_value(4),
        );
        let shard_a = with_sentinel_offset_tombstones(&ctx.ks_config, &shard_a, len_word);
        loader.seed(positions[0], shard_a);

        let mut dirty_entries: Vec<(u64, Option<u64>)> = vec![(1, None), (2, None), (3, None)];
        for k in 101..=163u64 {
            dirty_entries.push((k, Some(k + 50_000)));
        }
        let cmd = flush_command(ctx.id(), build_dirty(&dirty_entries), current_levels);
        let (_orig, new_levels) =
            handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
        assert!(new_levels.is_sharded(), "{len_word:#x}");
        assert_eq!(new_levels.shards().len(), 1, "{len_word:#x}");
        assert!(new_levels.shards().contains_key(&shard_key(100)));
    }
}

/// A user compactor never sees a sentinel-offset tombstone, so it
/// cannot drop it and bring back the value it shadows in a deeper level.
#[test]
fn compactor_keeps_sentinel_offset_tombstones() {
    let ctx = make_ctx(false, 1024 * 1024);
    for len_word in [0, 0x3FFF_FFFF] {
        let mut table = build_table(2);
        table.remove(
            Bytes::from(3u64.to_be_bytes().to_vec()),
            WalPosition::test_value(3),
        );
        let mut table = with_sentinel_offset_tombstones(&ctx.ks_config, &table, len_word);
        let mut shown: Vec<Bytes> = Vec::new();
        table.compact_with(|keys| {
            shown.extend(keys.cloned());
            HashSet::new()
        });
        assert_eq!(shown.len(), 2, "{len_word:#x}");
        assert_eq!(
            table.get(&3u64.to_be_bytes()),
            Some(WalPosition::INVALID),
            "{len_word:#x}"
        );
        table.clean_self();
        assert!(table.is_empty(), "{len_word:#x}");
    }
}

#[test]
fn case_b_gap_key_routed_to_predecessor_shard() {
    // Shards A (1..=50) and B (200..=300). Dirty key 100 lies in the
    // gap; the predecessor rule sends it to A, extending A.max_key.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, _) = seed_sharded_cell(&loader, &[(1, 50), (200, 300)]);

    let mut dirty_entries: Vec<(u64, Option<u64>)> =
        (1..=65u64).map(|k| (k, Some(k + 10_000))).collect();
    // The single gap-key that should land in A.
    dirty_entries.push((100, Some(100_000)));
    let dirty = build_dirty(&dirty_entries);

    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    assert_eq!(
        new_a.max_key,
        shard_key(100),
        "gap key 100 extends shard A's max_key",
    );
    assert!(
        shard_entries(&loader, new_a.position).contains(&100),
        "key 100 is present in shard A",
    );
    // Shard B is untouched.
    let new_b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert_eq!(new_b.max_key, shard_key(300));
}

#[test]
fn case_b_rewritten_shard_splits_when_oversized() {
    // Tiny frag_size forces a re-split when shard A grows past
    // frag_size/2 after the merge.
    let ctx = make_ctx(true, 4096);
    let loader = RecordingLoader::new();
    let (current_levels, _) = seed_sharded_cell(&loader, &[(1, 100), (10_000, 10_010)]);

    // 500 dirty inserts in shard A's extended range so the rewritten
    // shard A blob crosses the 2 KiB threshold and re-splits.
    let dirty_entries: Vec<(u64, Option<u64>)> =
        (1..=500u64).map(|k| (k, Some(k + 1_000))).collect();
    let dirty = build_dirty(&dirty_entries);

    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    assert!(new_levels.is_sharded());
    // Started with 2 shards; A got split into multiple, B is untouched.
    assert!(
        new_levels.shards().len() > 2,
        "shard A was re-split: total shards > 2, got {}",
        new_levels.shards().len(),
    );
    // B's btree entry survives unchanged.
    let new_b = new_levels.shards().get(&shard_key(10_000)).unwrap();
    assert_eq!(new_b.max_key, shard_key(10_010));
}

#[test]
fn case_b_all_keys_tombstoned_collapses_to_empty_promoted() {
    // One shard with 3 keys; all tombstoned + a few padding inserts
    // in a separate range so we cross l0_max_entries. The shard's
    // entries are dropped; with no remaining shards, the cell
    // collapses to an empty `IndexLevels::promoted` blob.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, _) = seed_sharded_cell(&loader, &[(1, 3)]);

    let mut dirty_entries: Vec<(u64, Option<u64>)> = vec![(1, None), (2, None), (3, None)];
    // Padding to cross l0_max_entries=64. These go to the same shard
    // by the predecessor rule (they're > 3, so above the only shard's
    // max_key — predecessor is the single shard). Then they're also
    // tombstoned so the shard ends up empty.
    for k in 100..=200u64 {
        dirty_entries.push((k, None));
    }
    let dirty = build_dirty(&dirty_entries);

    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();
    assert!(
        !new_levels.is_sharded(),
        "empty-shard cell collapses to unsharded",
    );
    assert!(
        new_levels.l1().is_some(),
        "fallback is IndexLevels::promoted"
    );
}

#[test]
fn case_b_sharded_l0_path_preserves_shards() {
    // Sharded cell + a tiny dirty L0 that doesn't trigger promote.
    // Flusher writes the new L0 and keeps the shard btree intact.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 50), (200, 300)]);

    // Tiny dirty: 10 entries, below l0_max_entries=64.
    let dirty_entries: Vec<(u64, Option<u64>)> =
        (1..=10u64).map(|k| (k, Some(k + 10_000))).collect();
    let dirty = build_dirty(&dirty_entries);

    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(new_levels.is_sharded(), "shards preserved on L0-only flush");
    assert!(new_levels.l0().is_some(), "new L0 written");
    let s = new_levels.shards();
    assert_eq!(s.len(), 2);
    // Both shard btree entries are unchanged.
    assert_eq!(s.get(&shard_key(1)).unwrap().position, positions[0]);
    assert_eq!(s.get(&shard_key(200)).unwrap().position, positions[1]);
    // Exactly one flush (the new L0).
    assert_eq!(loader.flush_count(), 1);
}

/// Builds a ForceRelocate command for the given levels with the supplied
/// positions flagged for relocation.
fn force_relocate_command(
    ks: KeySpace,
    levels: IndexLevels,
    relocate_positions: impl IntoIterator<Item = WalPosition>,
) -> IndexFlushCommand {
    IndexFlushCommand::new(
        ks,
        CellId::Integer(0),
        FlushKind::ForceRelocate {
            levels,
            relocate_positions: relocate_positions.into_iter().collect(),
        },
    )
}

#[test]
fn sharded_force_relocate_rewrites_only_flagged_shards() {
    // Two shards seeded. Flag only shard A's position for relocation;
    // shard B must keep its WAL blob position, A must move.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 5), (100, 200)]);
    let pos_a = positions[0];
    let pos_b = positions[1];

    let cmd = force_relocate_command(ctx.id(), current_levels, [pos_a]);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(new_levels.is_sharded(), "sharded shape preserved");
    assert_eq!(new_levels.shards().len(), 2);
    assert_eq!(new_levels.l0(), None);

    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let new_b = new_levels.shards().get(&shard_key(100)).unwrap();
    assert_ne!(new_a.position, pos_a, "shard A reflushed at fresh position");
    assert_eq!(new_a.max_key, shard_key(5), "shard A bounds unchanged");
    assert_eq!(new_b.position, pos_b, "shard B untouched");
    assert_eq!(new_b.max_key, shard_key(200));
    // Exactly one flush: shard A's rewrite. B is untouched, no L0.
    assert_eq!(loader.flush_count(), 1);

    // Content of the rewritten shard A blob equals the original.
    let a_keys = shard_entries(&loader, new_a.position);
    assert_eq!(a_keys, vec![1, 2, 3, 4, 5]);
}

#[test]
fn sharded_force_relocate_rewrites_all_flagged() {
    // Flag both shards: both move, ordering and bounds preserved.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 5), (100, 110)]);

    let cmd = force_relocate_command(ctx.id(), current_levels, [positions[0], positions[1]]);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(new_levels.is_sharded());
    assert_eq!(new_levels.shards().len(), 2);
    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let new_b = new_levels.shards().get(&shard_key(100)).unwrap();
    assert_ne!(new_a.position, positions[0]);
    assert_ne!(new_b.position, positions[1]);
    assert_eq!(loader.flush_count(), 2);
}

#[test]
fn sharded_force_relocate_rewrites_l0_when_flagged() {
    // Sharded cell carrying an L0. Flag only the L0 blob — shards stay
    // in place, L0 moves.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (sharded_levels, positions) = seed_sharded_cell(&loader, &[(1, 5), (100, 110)]);
    // Seed an L0 blob.
    let l0_pos = WalPosition::new(7_000, 64);
    let mut l0_table = IndexTable::default();
    l0_table.insert(
        Bytes::from(50u64.to_be_bytes().to_vec()),
        WalPosition::test_value(99),
    );
    loader.seed(l0_pos, l0_table);
    let levels = IndexLevels::sharded_with_l0(l0_pos, sharded_levels.shards().clone());

    let cmd = force_relocate_command(ctx.id(), levels, [l0_pos]);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(new_levels.is_sharded());
    // L0 moved.
    let new_l0 = new_levels.l0().expect("L0 still present");
    assert_ne!(new_l0, l0_pos, "L0 rewritten at fresh position");
    // Shards untouched.
    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let new_b = new_levels.shards().get(&shard_key(100)).unwrap();
    assert_eq!(new_a.position, positions[0]);
    assert_eq!(new_b.position, positions[1]);
    // Exactly one flush: the L0 rewrite.
    assert_eq!(loader.flush_count(), 1);
}

#[test]
fn dirty_sharded_l0_write_relocates_flagged_shard() {
    // Small dirty overlay → L0-write branch (no promote). Existing shards
    // carry over in `new_levels`. The post-pass must rewrite the flagged
    // shard at a fresh position; the unflagged shard stays.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 5), (100, 110)]);
    let pos_a = positions[0];
    let pos_b = positions[1];

    // 5 dirty entries — well below l0_max_entries=64, so no promote.
    let dirty: Vec<(u64, Option<u64>)> = (1..=5u64).map(|k| (k, Some(k + 1000))).collect();
    let cmd =
        flush_command_with_relocation(ctx.id(), build_dirty(&dirty), current_levels, [pos_a]);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    // Shape: sharded with fresh L0.
    assert!(new_levels.is_sharded());
    assert!(new_levels.l0().is_some(), "L0-write branch wrote a new L0");
    assert_eq!(new_levels.shards().len(), 2);

    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let new_b = new_levels.shards().get(&shard_key(100)).unwrap();
    assert_ne!(
        new_a.position, pos_a,
        "flagged shard A reflushed by post-pass"
    );
    assert_eq!(new_b.position, pos_b, "unflagged shard B preserved");
}

#[test]
fn dirty_sharded_resharding_relocates_untouched_flagged_shard() {
    // Big dirty overlay → re-sharding rewrites the touched shard. The other
    // shard is untouched by re-sharding but flagged for relocation; the
    // post-pass must rewrite it.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 100), (200, 300)]);
    let pos_b = positions[1];

    // 65 overwrites in shard A's range → re-sharding rewrites A. Flag shard B.
    let dirty: Vec<(u64, Option<u64>)> = (1..=65u64).map(|k| (k, Some(k + 10_000))).collect();
    let cmd =
        flush_command_with_relocation(ctx.id(), build_dirty(&dirty), current_levels, [pos_b]);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(new_levels.is_sharded());
    assert_eq!(new_levels.l0(), None, "promote vacated L0");
    let new_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let new_b = new_levels.shards().get(&shard_key(200)).unwrap();
    // Both shards moved: A via re-sharding, B via the post-pass.
    assert_ne!(new_a.position, positions[0]);
    assert_ne!(new_b.position, pos_b);
    assert_eq!(new_b.max_key, shard_key(300), "B bounds preserved");
}

#[test]
fn dirty_unsharded_l0_write_relocates_stale_l1() {
    // Unsharded post-promote cell ([INVALID, L1]) with a small dirty
    // overlay → L0-write branch produces [new_L0, old_L1]. The old L1
    // is flagged; post-pass must rewrite it.
    let ctx = make_ctx(false, 1024 * 1024);
    let loader = RecordingLoader::new();
    let l1_pos = WalPosition::new(7_000, 64);
    let mut l1_table = IndexTable::default();
    l1_table.insert(
        Bytes::from(50u64.to_be_bytes().to_vec()),
        WalPosition::test_value(99),
    );
    loader.seed(l1_pos, l1_table);
    let current_levels = IndexLevels::promoted(l1_pos);

    let dirty: Vec<(u64, Option<u64>)> = (1..=5u64).map(|k| (k, Some(k + 1000))).collect();
    let cmd =
        flush_command_with_relocation(ctx.id(), build_dirty(&dirty), current_levels, [l1_pos]);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    assert!(!new_levels.is_sharded());
    assert!(new_levels.l0().is_some(), "fresh L0 written");
    let new_l1 = new_levels.l1().expect("L1 carried over");
    assert_ne!(new_l1, l1_pos, "stale L1 reflushed by post-pass");
}

#[test]
fn promote_reclaims_index_entries_below_min_wal_position() {
    // Entries a relocation filter removed keep their index entry in L1
    // after the WAL prefix holding their data is reclaimed. A promote
    // rewrites the whole blob, so it must drop everything below the WAL
    // floor; otherwise that index space is never reclaimed.
    let ctx = make_ctx(false, 1024 * 1024);
    let loader = RecordingLoader::new();
    let l1_pos = WalPosition::new(7_000, 64);
    loader.seed(
        l1_pos,
        build_dirty(&[
            (1, Some(100)),
            (2, Some(150)),
            (3, Some(180)),
            (4, Some(200)), // exactly at the floor: still readable
            (5, Some(9_000)),
        ]),
    );
    loader.set_min_wal_position(200);

    // > l0_max_entries=64 dirty entries, all above the floor, so the
    // flusher promotes L0 into L1.
    let dirty: Vec<(u64, Option<u64>)> =
        (100..=200u64).map(|k| (k, Some(k + 10_000))).collect();
    let cmd = flush_command(ctx.id(), build_dirty(&dirty), IndexLevels::promoted(l1_pos));

    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    let new_l1 = new_levels.l1().expect("promote writes a new L1");
    let keys: Vec<u64> = index_entries(&loader, new_l1)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    for reclaimed in [1u64, 2, 3] {
        assert!(
            !keys.contains(&reclaimed),
            "key {reclaimed} points below the WAL floor and must be reclaimed: {keys:?}"
        );
    }
    assert!(keys.contains(&4), "position == floor is still readable");
    assert!(keys.contains(&5), "position above floor must be kept");
    assert_eq!(
        keys.len(),
        2 + dirty.len(),
        "only stale entries are dropped"
    );
}

#[test]
fn sharded_promote_reclaims_entries_below_min_wal_position() {
    // Same reclaim for the sharded promote, limited to the shards that are
    // rewritten anyway. Untouched shards keep their blob until a later
    // promote touches them.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, positions) = seed_sharded_cell(&loader, &[(1, 100), (200, 300)]);
    // Seeded entries carry position == key, so keys below 80 in shard A
    // sit under the floor.
    loader.set_min_wal_position(80);

    // 65 dirty overwrites inside shard A's range (> l0_max_entries=64).
    let dirty: Vec<(u64, Option<u64>)> = (1..=65u64).map(|k| (k, Some(k + 10_000))).collect();
    let cmd = flush_command(ctx.id(), build_dirty(&dirty), current_levels);

    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::None).unwrap();

    let shard_a = new_levels.shards().get(&shard_key(1)).unwrap();
    let keys: Vec<u64> = index_entries(&loader, shard_a.position)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert!(
        keys.contains(&65),
        "keys rewritten above the floor must survive"
    );
    assert!(
        !keys.contains(&70),
        "untouched seeded key below the floor must be reclaimed: {keys:?}"
    );
    assert!(keys.contains(&80), "position == floor is still readable");
    assert_eq!(keys.len(), 65 + 21, "keys 66..=79 reclaimed");

    let shard_b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert_eq!(
        shard_b.position, positions[1],
        "untouched shard keeps its blob"
    );
}

#[test]
fn relocation_cutoff_defers_promoted_l1_cleanup() {
    // The relocation cutoff pass only rewrites the overlay/L0 view. On a
    // clean post-promote cell ([INVALID, L1], empty overlay) there is
    // nothing to rewrite, so it is a no-op and the below-cutoff entries
    // stay in L1 until a later promote reclaims them. This is the eventual
    // cleanup contract: a removed record disappears eventually, not
    // necessarily when relocation returns.
    let ctx = make_ctx(false, 1024 * 1024);
    let loader = RecordingLoader::new();
    let l1_pos = WalPosition::new(7_000, 64);
    loader.seed(l1_pos, build_dirty(&[(1, Some(100)), (2, Some(150))]));
    let cmd = flush_command(
        ctx.id(),
        IndexTable::default(),
        IndexLevels::promoted(l1_pos),
    );

    let result = handle_command(
        &loader,
        &cmd,
        &ctx,
        RelocationFlush::Cutoff(LastProcessed::new(200)),
    );

    assert!(result.is_none(), "no overlay entries to rewrite");
    assert_eq!(
        loader.flush_count(),
        0,
        "cutoff cleanup must not rewrite L1 eagerly"
    );
}

#[test]
fn sharded_relocation_updates_repoint_keys_in_their_shard() {
    // Shards A [1, 100] and B [200, 300] (position == key); the dirty
    // overlay holds 50 (also in A) and 400 (in no shard). Updates for 10
    // (A only), 50 (overlay shadows A), 250 (B only) and 400 (overlay
    // only): the overlay keys re-point in the new L0, the shard-only keys
    // in their shard, and the shadowed shard copy of 50 is left alone.
    let ctx = make_ctx(true, 1024 * 1024);
    let (loader, positions, new_levels) = sharded_relocation_flush(
        &ctx,
        &[(50, Some(5_000)), (400, Some(5_001))],
        relocation_updates(
            LastProcessed::new(6_000),
            &[(10, 10_010), (50, 10_050), (250, 10_250), (400, 10_400)],
        ),
    );

    assert!(new_levels.is_sharded());
    assert_eq!(
        index_entries(&loader, new_levels.l0().expect("new L0 written")),
        vec![(50, 10_050), (400, 10_400)]
    );
    let a = new_levels.shards().get(&shard_key(1)).unwrap();
    assert_ne!(a.position, positions[0], "shard A rewritten");
    assert_eq!(a.max_key, shard_key(100), "shard A bounds unchanged");
    let a_entries = index_entries(&loader, a.position);
    assert_eq!(a_entries.len(), 100);
    assert!(a_entries.contains(&(10, 10_010)));
    assert!(
        a_entries.contains(&(50, 50)),
        "shadowed shard copy untouched"
    );
    let b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert_ne!(b.position, positions[1], "shard B rewritten");
    let b_entries = index_entries(&loader, b.position);
    assert_eq!(b_entries.len(), 101);
    assert!(b_entries.contains(&(250, 10_250)));
    assert!(b_entries.contains(&(200, 200)));
    // Shard A, shard B, the new L0.
    assert_eq!(loader.flush_count(), 3);
}

#[test]
fn sharded_relocation_updates_leave_other_shards_in_place() {
    // Only shard A owns a re-pointed key; B keeps its blob. The update for
    // 150 sits in the gap between the shards: no level holds it, so it is
    // dropped.
    let ctx = make_ctx(true, 1024 * 1024);
    let (loader, positions, new_levels) = sharded_relocation_flush(
        &ctx,
        &[(400, Some(5_001))],
        relocation_updates(LastProcessed::new(6_000), &[(10, 10_010), (150, 10_150)]),
    );

    assert_eq!(new_levels.shards().len(), 2);
    let a = new_levels.shards().get(&shard_key(1)).unwrap();
    assert_ne!(a.position, positions[0], "shard A rewritten");
    assert!(index_entries(&loader, a.position).contains(&(10, 10_010)));
    let b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert_eq!(b.position, positions[1], "shard B untouched");
    // Shard A and the new L0.
    assert_eq!(loader.flush_count(), 2);
    assert_eq!(
        ctx.metrics
            .l1_shard_rewritten_total
            .with_label_values(&[ctx.name()])
            .get(),
        1,
        "only shard A counts as rewritten"
    );
}

#[test]
fn sharded_relocation_updates_skip_keys_at_or_past_the_frontier() {
    // The compare-and-set only re-points positions below the relocation
    // frontier. With the frontier at 5, key 10 (position 10) stays put
    // and its shard is not rewritten.
    let ctx = make_ctx(true, 1024 * 1024);
    let (loader, positions, new_levels) = sharded_relocation_flush(
        &ctx,
        &[(400, Some(5_001))],
        relocation_updates(LastProcessed::new(5), &[(10, 10_010)]),
    );

    assert_eq!(
        new_levels.shards().get(&shard_key(1)).unwrap().position,
        positions[0]
    );
    assert_eq!(
        new_levels.shards().get(&shard_key(200)).unwrap().position,
        positions[1]
    );
    // Only the new L0.
    assert_eq!(loader.flush_count(), 1);
    assert_eq!(
        ctx.metrics
            .l1_shard_rewritten_total
            .with_label_values(&[ctx.name()])
            .get(),
        0,
        "a shard the compare-and-set leaves alone is not counted as rewritten"
    );
}

#[test]
fn sharded_promote_applies_relocation_updates() {
    // 65 dirty overwrites in A's range force a re-sharding promote. The
    // update for key 1 hits its dirty copy; those for 70 (A, not dirty)
    // and 250 (B) go to their shards before the promote folds the dirty
    // keys into A.
    let ctx = make_ctx(true, 1024 * 1024);
    let dirty: Vec<(u64, Option<u64>)> = (1..=65u64).map(|k| (k, Some(k + 1_000))).collect();
    let (loader, positions, new_levels) = sharded_relocation_flush(
        &ctx,
        &dirty,
        relocation_updates(
            LastProcessed::new(6_000),
            &[(1, 20_001), (70, 20_070), (250, 20_250)],
        ),
    );

    assert!(new_levels.is_sharded());
    assert_eq!(new_levels.l0(), None, "promote leaves no L0");
    let a = new_levels.shards().get(&shard_key(1)).unwrap();
    let a_entries = index_entries(&loader, a.position);
    assert_eq!(a_entries.len(), 100);
    assert!(a_entries.contains(&(1, 20_001)), "dirty copy re-pointed");
    assert!(a_entries.contains(&(2, 1_002)), "dirty copy kept");
    assert!(a_entries.contains(&(70, 20_070)), "shard copy re-pointed");
    assert!(a_entries.contains(&(80, 80)), "untouched shard copy kept");
    let b = new_levels.shards().get(&shard_key(200)).unwrap();
    assert_ne!(b.position, positions[1], "shard B rewritten");
    let b_entries = index_entries(&loader, b.position);
    assert_eq!(b_entries.len(), 101);
    assert!(b_entries.contains(&(250, 20_250)));
}

#[test]
fn relocation_updates_repoint_shard_entries() {
    // Relocated keys that live only in a shard are re-pointed. A newer
    // write or a tombstone in the overlay wins over the relocated copy.
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, _) = seed_sharded_cell(&loader, &[(1, 100), (200, 300)]);
    let dirty = build_dirty(&[(7, Some(2_000)), (9, None)]);
    let mut updates = RelocationUpdates::new(LastProcessed::new(1_000));
    for k in [5u64, 250, 7, 9] {
        updates.add(
            Bytes::from(k.to_be_bytes().to_vec()),
            WalPosition::test_value(10_000 + k),
        );
    }
    let cmd = flush_command(ctx.id(), dirty, current_levels);
    let (_orig, new_levels) =
        handle_command(&loader, &cmd, &ctx, RelocationFlush::Updates(updates)).unwrap();

    let l0 = loader.blobs.lock()[&new_levels.l0().unwrap().offset()].clone();
    let lookup = |k: u64| {
        let key = k.to_be_bytes();
        if l0.get_update_position(&Bytes::from(key.to_vec())).is_some() {
            return l0.get(&key).filter(|p| p.is_valid()).map(|p| p.offset());
        }
        let shard = new_levels.shard_for(&key)?;
        let table = loader.blobs.lock()[&shard.position.offset()].clone();
        table.get(&key).map(|p| p.offset())
    };
    assert_eq!(lookup(5), Some(10_005), "shard entry re-pointed");
    assert_eq!(lookup(250), Some(10_250), "second shard re-pointed");
    assert_eq!(lookup(7), Some(2_000), "newer write wins");
    assert_eq!(lookup(9), None, "tombstone wins");
    assert_eq!(lookup(6), Some(6), "untouched key keeps its position");
}

#[test]
fn resharding_repeated_promotes_stay_consistent() {
    // Two consecutive re-sharding promotes on the same cell. Each promote
    // dirties a different shard; both shards must end up with the
    // expected content after the second pass, and the untouched shard
    // from the second promote must still point at the blob the first
    // promote wrote (not the original seed).
    let ctx = make_ctx(true, 1024 * 1024);
    let loader = RecordingLoader::new();
    let (current_levels, _) = seed_sharded_cell(&loader, &[(1, 100), (200, 300)]);

    // Promote 1: 65 overwrites in shard A's range.
    let dirty1: Vec<(u64, Option<u64>)> = (1..=65u64).map(|k| (k, Some(k + 10_000))).collect();
    let cmd1 = flush_command(ctx.id(), build_dirty(&dirty1), current_levels);
    let (_orig, levels_after_1) =
        handle_command(&loader, &cmd1, &ctx, RelocationFlush::None).unwrap();
    assert!(levels_after_1.is_sharded());
    let pos_b_after_1 = levels_after_1
        .shards()
        .get(&shard_key(200))
        .unwrap()
        .position;

    // Promote 2: 65 overwrites in shard B's range. Shard A is now
    // "untouched" by this promote — its btree entry should carry the
    // position written in promote 1, not the original seed.
    let dirty2: Vec<(u64, Option<u64>)> =
        (200..=264u64).map(|k| (k, Some(k + 20_000))).collect();
    let cmd2 = flush_command(ctx.id(), build_dirty(&dirty2), levels_after_1.clone());
    let (_orig, levels_after_2) =
        handle_command(&loader, &cmd2, &ctx, RelocationFlush::None).unwrap();
    assert!(levels_after_2.is_sharded());
    assert_eq!(levels_after_2.shards().len(), 2);

    // Shard A's position carries through unchanged from promote 1.
    let a_after_2 = levels_after_2.shards().get(&shard_key(1)).unwrap();
    assert_eq!(
        a_after_2.position,
        levels_after_1.shards().get(&shard_key(1)).unwrap().position,
        "shard A untouched in promote 2 keeps promote-1 position",
    );
    // Shard B got rewritten, so its position changed.
    let b_after_2 = levels_after_2.shards().get(&shard_key(200)).unwrap();
    assert_ne!(b_after_2.position, pos_b_after_1);
    // Content check: shard B's blob contains keys 200..=300 (all
    // original plus the overwrites — same set).
    let b_keys = shard_entries(&loader, b_after_2.position);
    assert_eq!(b_keys.first(), Some(&200));
    assert_eq!(b_keys.last(), Some(&300));
    assert_eq!(b_keys.len(), 101);
}
