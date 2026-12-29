use super::flat::{decode_kind_from_len, encode_kind_in_len};
use super::*;
use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeyType};

#[cfg(feature = "experimental-distributed")]
#[test]
fn update_version_moves_a_flat_version_under_a_newer_write() {
    let at = WalPosition::test_value;
    let key = Bytes::from(vec![1u8]);
    let held = LastProcessed::new(20);
    let mut table = IndexTable::<WalPosition>::default();
    table.insert(key.clone(), at(10));
    table.promote_to_flat_unconditionally(held);
    table.insert(key.clone(), at(30));

    assert!(table.update_version(
        &key,
        |version| WalPosition::tagged_into_position(version) == at(10),
        |version| *version = WalPosition::tag(at(15), IndexEntryKind::Modified),
    ));
    assert_eq!(table.get_at(&key, held), Some(at(15)));
    assert_eq!(table.get(&key), Some(at(30)));

    table.promote_to_flat_unconditionally(held);
    assert_eq!(table.get_at(&key, held), Some(at(15)));
    assert_eq!(table.get(&key), Some(at(30)));
}

/// An entry at the tombstone sentinel offset is a tombstone whatever its
/// kind and length, in the overlay and once cleaned.
#[test]
fn test_sentinel_offset_entry_reads_as_tombstone() {
    for len in [0, 0x3FFF_FFFF] {
        let legacy = WalPosition::new(WalPosition::INVALID.offset(), len);
        let mut table = IndexTable::default();
        table.insert(Bytes::from(vec![1u8]), legacy);
        table.insert(Bytes::from(vec![2u8]), WalPosition::test_value(100));
        assert_eq!(table.get(&[1]), Some(WalPosition::INVALID), "overlay");
        table.clean_self();
        assert_eq!(table.get(&[1]), Some(WalPosition::INVALID), "cleaned");
        assert_eq!(table.get(&[2]), Some(WalPosition::test_value(100)));
    }
}

#[test]
fn test_encode_decode_kind_in_len() {
    for (kind, expected_bits) in [
        (IndexEntryKind::Clean, 0u32),
        (IndexEntryKind::Modified, 1u32),
        (IndexEntryKind::Removed, 2u32),
    ] {
        let len = 0x1234_5678u32; // arbitrary value that fits in 30 bits
        let encoded = encode_kind_in_len(len, kind);
        assert_eq!(encoded >> 30, expected_bits);
        let (decoded_len, decoded_kind) = decode_kind_from_len(encoded);
        assert_eq!(decoded_len, len);
        assert_eq!(decoded_kind, kind);
    }
}

#[test]
fn test_var_len_iterator() {
    let data: DataOverlay = data_overlay([
        (vec![1, 2, 3].into(), iwp(22)),
        (vec![2, 5].into(), iwp(23)),
        (vec![].into(), iwp(25)),
    ]);
    let key_bytes: usize = data.keys().map(|k| k.len()).sum();
    let index: IndexTable = IndexTable {
        data,
        key_bytes,
        flat: Default::default(),
        key_size: None,
        dirty_count: 0,
    };
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = KeySpace::first();
    let ks = shape.ks(ks);
    let mut buf = BytesMut::new();
    index.serialize_index_entries(ks, &mut buf);
    let mut iterator = VariableLenKeyIndexIterator::new(&buf);
    assert_eq!((0, u8ref(&[]), wp(25)), iterator.next().unwrap());
    assert_eq!((13, u8ref(&[1, 2, 3]), wp(22)), iterator.next().unwrap());
    assert_eq!((13 + 16, u8ref(&[2, 5]), wp(23)), iterator.next().unwrap());
}

fn iwp(n: u64) -> TaggedWalPosition {
    TaggedWalPosition::new_clean(wp(n))
}
fn wp(n: u64) -> WalPosition {
    WalPosition::new(n, 15)
}

/// Build a `data` overlay from `(key, position)` tuples, grouping positions
/// by key and keeping each key's list ascending — the in-memory shape the
/// production write path maintains.
fn data_overlay(entries: impl IntoIterator<Item = (Bytes, TaggedWalPosition)>) -> DataOverlay {
    let mut map: DataOverlay = BTreeMap::new();
    for (k, v) in entries {
        map.entry(k).or_default().push(v);
    }
    for positions in map.values_mut() {
        positions.sort();
    }
    map
}

fn u8ref(a: &[u8]) -> &[u8] {
    a
}

#[test]
fn test_unmerge_flushed() {
    let mut index = IndexTable::default();
    index.insert(vec![1].into(), WalPosition::test_value(2));
    index.insert(vec![2].into(), WalPosition::test_value(3));
    index.insert(vec![6].into(), WalPosition::test_value(4));
    let mut index2 = index.clone();
    index2.insert(vec![1].into(), WalPosition::test_value(5));
    index2.insert(vec![3].into(), WalPosition::test_value(8));
    let len_before = index2.len();
    index2.unmerge_flushed(&index, LastProcessed::new_test(u64::MAX));
    let len_after = index2.len();
    assert_eq!(len_after as i64 - len_before as i64, -2);
    let data = index2.into_data().into_iter().collect::<Vec<_>>();
    assert_eq!(
        data,
        vec![
            (vec![1].into(), WalPosition::test_value(5)),
            (vec![3].into(), WalPosition::test_value(8))
        ]
    );
}

#[test]
fn test_unmerge_flushed_with_position_filter() {
    let mut index = IndexTable::default();
    // Original index has entries at positions 2, 3, 4
    index.insert(vec![1].into(), WalPosition::test_value(2));
    index.insert(vec![2].into(), WalPosition::test_value(3));
    index.insert(vec![6].into(), WalPosition::test_value(4));

    let mut index2 = index.clone();
    // New entries at positions 5 and 8
    index2.insert(vec![1].into(), WalPosition::test_value(5));
    index2.insert(vec![3].into(), WalPosition::test_value(8));

    // With last_processed=4, only entries at positions 2 and 3 should be unmerged
    let len_before = index2.len();
    index2.unmerge_flushed(&index, LastProcessed::new_test(4));
    let len_after = index2.len();
    assert_eq!(len_after as i64 - len_before as i64, -1);
    let data = index2.into_data().into_iter().collect::<Vec<_>>();
    assert_eq!(
        data,
        vec![
            (vec![1].into(), WalPosition::test_value(5)),
            (vec![3].into(), WalPosition::test_value(8)),
            (vec![6].into(), WalPosition::test_value(4)) // This one wasn't unmerged because offset > 3
        ]
    );
}

/// Multi-position keys through `unmerge_flushed`'s per-key diff: matched
/// flushed positions leave `data`, the in-flight remainder and
/// post-snapshot writes stay, a fully-flushed key drops out entirely, and
/// keys absent from the snapshot are untouched.
#[test]
fn test_unmerge_flushed_multi_position_backlog() {
    let mut original = IndexTable::default();
    // Key [1]: backlog of three flushed positions plus one in-flight write.
    original.insert(vec![1].into(), WalPosition::test_value(1));
    original.insert(vec![1].into(), WalPosition::test_value(2));
    original.insert(vec![1].into(), WalPosition::test_value(3));
    original.insert(vec![1].into(), WalPosition::test_value(6));
    // Key [2]: fully flushed.
    original.insert(vec![2].into(), WalPosition::test_value(4));
    original.insert(vec![2].into(), WalPosition::test_value(5));
    let mut live = original.clone();
    // Writes landing while the flush is in flight.
    live.insert(vec![1].into(), WalPosition::test_value(7));
    live.insert(vec![3].into(), WalPosition::test_value(8));

    // Frontier 6: offsets 1-5 are flushed; 6, 7, 8 are in flight.
    live.unmerge_flushed(&original, LastProcessed::new_test(6));

    let offsets = |t: &IndexTable, k: &[u8]| {
        t.data
            .get(k)
            .map(|p| p.iter().map(|v| v.offset).collect::<Vec<_>>())
    };
    // Key [1] keeps its in-flight original (6) and the post-snapshot write (7).
    assert_eq!(offsets(&live, &[1]), Some(vec![6, 7]));
    // Key [2] was fully flushed and leaves `data` entirely.
    assert_eq!(offsets(&live, &[2]), None);
    // Key [3] holds only a post-snapshot write and is untouched.
    assert_eq!(offsets(&live, &[3]), Some(vec![8]));
    assert_eq!(live.len(), 2);
}

/// Production value of `PROMOTE_THRESHOLD`, which cfg(test) rebinds to 0;
/// the trigger tests pass it explicitly to exercise the production gate.
const PROD_KEY_THRESHOLD: usize = 128;

/// Insert one position per key at consecutive offsets, advancing `offset`.
fn insert_round(table: &mut IndexTable, keys: &[Bytes], offset: &mut u64) {
    for key in keys {
        table.insert(key.clone(), WalPosition::test_value(*offset));
        *offset += 1;
    }
}

/// Demote `key`'s latest data position to Clean in place. Offset/len are
/// unchanged so list order holds; stats stay stale until the next recount.
fn demote_latest_to_clean(table: &mut IndexTable, key: &[u8]) {
    let positions = table.data.get_mut(key).expect("key not present in data");
    let latest = positions
        .last_mut()
        .expect("data positions are never empty");
    *latest = latest.as_clean_modified();
}

/// Timing canary for `unmerge_flushed` on a hot few-key backlog (a ~5-key
/// `disable_unload` cell accumulating one overlay position per write).
/// Must stay linear: expect ~2x per doubling; ~4x means a quadratic
/// regression that stalls flush completions under the row mutex.
///
/// Run with:
/// `cargo test -p tidehunter repro_unmerge_flushed_quadratic -- --ignored --nocapture`
#[test]
#[ignore = "manual timing canary for the unmerge backlog cost"]
fn repro_unmerge_flushed_quadratic() {
    const KEYS: u32 = 5;
    let keys: Vec<Bytes> = (0..KEYS).map(|i| i.to_be_bytes().to_vec().into()).collect();
    for backlog_per_key in [25_000u64, 50_000, 100_000] {
        let mut live = IndexTable::default();
        let mut offset = 1u64;
        for _ in 0..backlog_per_key {
            insert_round(&mut live, &keys, &mut offset);
        }
        // The flusher snapshots the overlay here (`FlushKind::Flush { dirty }`).
        let flushed = live.clone();
        let frontier = LastProcessed::new_test(offset);
        // Writes that land while the flush is in flight force the
        // `unmerge_flushed` completion path over the whole backlog.
        insert_round(&mut live, &keys, &mut offset);
        let start = std::time::Instant::now();
        live.unmerge_flushed(&flushed, frontier);
        let elapsed = start.elapsed();
        // Only the in-flight write survives for each key.
        assert_eq!(live.len(), KEYS as usize);
        assert!(live.data.values().all(|p| p.len() == 1));
        println!(
            "backlog {backlog_per_key} positions x {KEYS} keys: unmerge_flushed took {elapsed:?}"
        );
    }
}

/// A hot cell with a handful of unique keys (far below
/// `PROD_KEY_THRESHOLD`) must still promote once its drainable positions
/// cross `PROMOTE_POSITIONS_THRESHOLD`, or the overlay grows one entry
/// per write until a flush.
#[test]
fn test_should_promote_on_position_backlog() {
    let keys: Vec<Bytes> = (0..3u32).map(|i| i.to_be_bytes().to_vec().into()).collect();
    let mut table = IndexTable::default();
    let mut offset = 1u64;
    // One position per key: neither trigger fires under the production
    // key threshold.
    insert_round(&mut table, &keys, &mut offset);
    assert!(!table.should_promote(PROD_KEY_THRESHOLD, LastProcessed::new_test(offset)));

    // Grow the backlog past PROMOTE_POSITIONS_THRESHOLD total positions,
    // tallying inserts directly rather than via the function under test.
    while (offset - 1) as usize <= IndexTable::<WalPosition>::PROMOTE_POSITIONS_THRESHOLD {
        insert_round(&mut table, &keys, &mut offset);
    }
    let frontier = LastProcessed::new_test(offset);
    // Every inserted position is below the frontier, so the count must
    // match the ground-truth insert tally.
    assert_eq!(
        table.drainable_position_count(frontier),
        (offset - 1) as usize
    );
    // Nothing is drainable while every position is unprocessed.
    assert!(!table.should_promote(PROD_KEY_THRESHOLD, LastProcessed::new_test(1)));
    // Past the frontier, the position trigger fires despite 3 unique keys.
    assert!(table.should_promote(PROD_KEY_THRESHOLD, frontier));

    // The promote drains the backlog to one flat entry per key, and the
    // trigger disarms.
    assert!(table.promote_to_flat_inner(PROD_KEY_THRESHOLD, frontier));
    assert!(table.data.is_empty());
    assert_eq!(table.flat_len(), keys.len());
    assert!(!table.should_promote(PROD_KEY_THRESHOLD, frontier));
}

/// A key whose latest position is at/above the frontier is not drainable
/// (`merge_into_flat` skips it whole), so it neither counts toward the
/// position trigger nor loses positions when another key's backlog
/// promotes.
#[test]
fn test_should_promote_skips_undrainable_keys() {
    let hot: Bytes = vec![1].into();
    let inflight: Bytes = vec![2].into();
    let mut table = IndexTable::default();
    let mut offset = 1u64;
    for _ in 0..=IndexTable::<WalPosition>::PROMOTE_POSITIONS_THRESHOLD {
        table.insert(hot.clone(), WalPosition::test_value(offset));
        offset += 1;
    }
    let frontier = LastProcessed::new_test(offset);
    table.insert(inflight.clone(), WalPosition::test_value(offset));
    // `inflight`'s only position sits at the frontier — undrainable; the
    // `hot` backlog alone trips the position trigger.
    assert_eq!(
        table.drainable_position_count(frontier),
        IndexTable::<WalPosition>::PROMOTE_POSITIONS_THRESHOLD + 1
    );
    assert!(table.should_promote(PROD_KEY_THRESHOLD, frontier));
    assert!(table.promote_to_flat_inner(PROD_KEY_THRESHOLD, frontier));
    // `hot` drained to a single flat entry; `inflight` stays in data.
    assert_eq!(table.flat_len(), 1);
    assert_eq!(table.data_unique_key_count(), 1);
    assert!(table.data.contains_key(&inflight));
}

#[test]
fn test_promote_to_flat_retains_unprocessed() {
    // Invariant: `promote_to_flat` only drains entries strictly below
    // `last_processed`; unprocessed entries stay in the BTreeMap so that
    // `clear_after_flush` (which assumes flat is fully processed) does not
    // observe them in flat. Without this the previously-fixed dirty-overlay
    // loss can resurface.
    let mut index = IndexTable::default();
    index.insert(vec![1].into(), WalPosition::test_value(100));
    index.insert(vec![2].into(), WalPosition::test_value(200));
    index.insert(vec![3].into(), WalPosition::test_value(500));

    // last_processed = 300: 100 and 200 are processed and promote into
    // flat; 500 is unprocessed and stays in the BTreeMap.
    index.promote_to_flat(LastProcessed::new(300));

    assert_eq!(index.flat_len(), 2);
    assert_eq!(index.data.len(), 1);
    assert_eq!(index.data_get_latest(&[3]).map(|v| v.offset), Some(500));

    // Retaining unprocessed against the same threshold clears flat
    // (everything in it is processed) and keeps the BTreeMap entry.
    index.retain_unprocessed(LastProcessed::new(300));
    assert!(index.flat.is_empty());
    assert_eq!(index.get(&[1]), None);
    assert_eq!(index.get(&[2]), None);
    assert_eq!(index.get(&[3]), Some(WalPosition::test_value(500)));
}

#[test]
fn test_retain_unprocessed_is_per_position() {
    // Flush completion keeps only the unprocessed suffix of every key: a
    // key overwritten past the frontier drops its processed position,
    // which the blob holds (re-pointed to a copy after a relocation).
    let mut index = IndexTable::default();
    index.insert(vec![1].into(), WalPosition::test_value(100));
    index.insert(vec![1].into(), WalPosition::test_value(500));
    index.insert(vec![2].into(), WalPosition::test_value(200));
    index.insert(vec![3].into(), WalPosition::test_value(400));
    index.insert(vec![3].into(), WalPosition::test_value(600));
    // Key 2 is fully processed and promotes into flat; the other keys
    // keep their whole lists in the BTreeMap.
    index.promote_to_flat_force(LastProcessed::new(300));
    assert_eq!(index.flat_len(), 1);
    assert_eq!(index.data.len(), 2);

    index.retain_unprocessed(LastProcessed::new(300));

    assert!(index.flat.is_empty());
    assert_eq!(index.get(&[2]), None);
    let positions =
        |key: &[u8]| -> Vec<u64> { index.data[key].iter().map(|v| v.offset).collect() };
    assert_eq!(positions(&[1]), vec![500]);
    assert_eq!(positions(&[3]), vec![400, 600]);
    assert_eq!(index.get_at(&[1], LastProcessed::new(300)), None);
    assert_eq!(index.get(&[1]), Some(WalPosition::test_value(500)));
    assert_eq!(
        index.get_at(&[3], LastProcessed::new(500)),
        Some(WalPosition::test_value(400))
    );
    assert_eq!(index.dirty_count(), 2);
    assert_eq!(index.key_bytes, 2);
}

#[test]
fn test_promote_to_flat_equal_key_unprocessed_keeps_flat() {
    // Coverage for `merge_walk`'s Equal-key handling under the filter: an
    // unprocessed BTreeMap write that shadows an existing flat entry must
    // (1) be skipped from the merge (the unprocessed value cannot be
    // promoted) and (2) leave the existing flat entry in place. The
    // BTreeMap entry stays as the in-memory shadow and read priority.
    let mut index = IndexTable::default();
    index.insert(vec![7].into(), WalPosition::test_value(100));
    // First promote: K@100 lands in flat.
    index.promote_to_flat(LastProcessed::new(200));
    assert_eq!(index.flat_len(), 1);
    assert!(index.data.is_empty());

    // Overwrite K with an unprocessed position (offset 500 > threshold 300).
    index.insert(vec![7].into(), WalPosition::test_value(500));
    assert_eq!(index.data.len(), 1);

    // Second promote with threshold 300: K@500 is unprocessed, so the merge
    // skips it and the existing flat K@100 stays put. K@500 remains in the
    // BTreeMap.
    index.promote_to_flat(LastProcessed::new(300));
    assert_eq!(index.flat_len(), 1);
    assert_eq!(index.data.len(), 1);
    assert_eq!(index.data_get_latest(&[7]).map(|v| v.offset), Some(500));
    // Read returns the BTreeMap value (newer write shadows flat).
    assert_eq!(index.get(&[7]), Some(WalPosition::test_value(500)));

    // Once last_processed catches up past 500, a follow-up promote folds
    // K@500 into flat, overwriting the stale K@100 entry.
    index.promote_to_flat(LastProcessed::new(600));
    assert_eq!(index.flat_len(), 1);
    assert!(index.data.is_empty());
    assert_eq!(index.get(&[7]), Some(WalPosition::test_value(500)));
}

#[test]
fn test_retain_above_position() {
    let mut index = IndexTable::default();
    // Add entries at different positions
    index.insert(vec![1].into(), WalPosition::test_value(100));
    index.insert(vec![2].into(), WalPosition::test_value(200));
    index.insert(vec![3].into(), WalPosition::test_value(300));
    index.insert(vec![4].into(), WalPosition::test_value(400));

    // Retain only entries with offset > 250
    let len_before = index.len();
    assert!(index.retain_above_position(LastProcessed::new(250), false));
    let len_after = index.len();
    assert_eq!(len_before - len_after, 2); // Removed 2 entries

    // Check remaining entries
    assert_eq!(index.len(), 2);
    assert!(index.get(&[1]).is_none()); // offset 100, removed
    assert!(index.get(&[2]).is_none()); // offset 200, removed
    assert_eq!(index.get(&[3]), Some(WalPosition::test_value(300))); // offset 300, kept
    assert_eq!(index.get(&[4]), Some(WalPosition::test_value(400))); // offset 400, kept
}

#[test]
fn test_next_entry() {
    let mut table = IndexTable::default();
    table.insert(vec![1, 2, 3, 4].into(), WalPosition::test_value(1));
    table.insert(vec![1, 2, 3, 7].into(), WalPosition::test_value(2));
    table.insert(vec![1, 2, 4, 5].into(), WalPosition::test_value(3));

    // Reverse = false

    // existing element - next found exclusive
    let next = table.next_entry(Some(vec![1, 2, 3, 7].into()), false);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 4, 5]));
    assert_eq!(next.1, WalPosition::test_value(3));

    // not existing element - next found exclusive
    let next = table.next_entry(Some(vec![1, 2, 3, 6].into()), false);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 3, 7]));
    assert_eq!(next.1, WalPosition::test_value(2));

    // existing element - next not found exclusive
    let next = table.next_entry(Some(vec![1, 2, 4, 5].into()), false);
    assert!(next.is_none());

    // not existing element - next not found inclusive
    let next = table.next_entry(Some(vec![1, 2, 4, 6].into()), false);
    assert!(next.is_none());

    // Reverse = true

    // existing element - next found exclusive
    let next = table.next_entry(Some(vec![1, 2, 3, 7].into()), true);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 3, 4]));
    assert_eq!(next.1, WalPosition::test_value(1));

    // not existing element - next found inclusive
    let next = table.next_entry(Some(vec![1, 2, 3, 8].into()), true);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 3, 7]));
    assert_eq!(next.1, WalPosition::test_value(2));

    // existing element - next not found exclusive
    let next = table.next_entry(Some(vec![1, 2, 3, 4].into()), true);
    assert!(next.is_none());

    // not existing element - next not found inclusive
    let next = table.next_entry(Some(vec![1, 2, 3, 3].into()), true);
    assert!(next.is_none());
}

#[test]
fn test_insert_while_iterating() {
    let mut table = IndexTable::default();
    table.insert(vec![1, 2, 3, 4].into(), WalPosition::test_value(1));
    table.insert(vec![1, 2, 3, 7].into(), WalPosition::test_value(2));

    let next = table.next_entry(Some(vec![1, 2, 3, 4].into()), false);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 3, 7]));
    assert_eq!(next.1, WalPosition::test_value(2));

    table.insert(vec![1, 2, 3, 6].into(), WalPosition::test_value(3));
    let next = table.next_entry(Some(vec![1, 2, 3, 4].into()), false);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 3, 6]));
    assert_eq!(next.1, WalPosition::test_value(3));
}

#[test]
fn test_promote_to_flat_basic() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    // Clean entries (simulate loaded state).
    table.demote_data_modified_to_clean();

    table.promote_to_flat(LastProcessed::new(u64::MAX));

    // BTreeMap should be empty after promotion.
    assert!(table.data.is_empty());
    assert_eq!(table.flat_len(), 3);

    // Lookups should still work.
    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(1)));
    assert_eq!(table.get(&[2]), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&[3]), Some(WalPosition::test_value(3)));
    assert_eq!(table.get(&[4]), None);
}

#[test]
fn test_promote_to_flat_with_remove() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.demote_data_modified_to_clean();
    // First promotion: flat gets [1, 2].
    table.promote_to_flat(LastProcessed::new(u64::MAX));

    // Now remove key [1] (goes to BTreeMap as Removed).
    table.remove(vec![1].into(), WalPosition::test_value(10));
    assert_eq!(table.get(&[1]), Some(WalPosition::INVALID)); // deleted

    // Add a new key.
    table.insert(vec![3].into(), WalPosition::test_value(5));
    table.demote_data_modified_to_clean();

    // Second promotion: flat has [1]=Removed, [2]=Clean, [3]=Clean — all 3 entries.
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    assert_eq!(table.flat_len(), 3);
    assert_eq!(table.get(&[1]), Some(WalPosition::INVALID)); // Removed → INVALID
    assert_eq!(table.get(&[2]), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&[3]), Some(WalPosition::test_value(5)));
}

#[test]
fn test_next_entry_after_promote() {
    let mut table = IndexTable::default();
    table.insert(vec![1, 2, 3, 4].into(), WalPosition::test_value(1));
    table.insert(vec![1, 2, 3, 7].into(), WalPosition::test_value(2));
    table.insert(vec![1, 2, 4, 5].into(), WalPosition::test_value(3));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));

    // Forward traversal after promotion.
    let next = table.next_entry(Some(vec![1, 2, 3, 7].into()), false);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 4, 5]));

    // Reverse traversal.
    let next = table.next_entry(Some(vec![1, 2, 3, 7].into()), true);
    let next = next.unwrap();
    assert_eq!(next.0, Bytes::from(vec![1, 2, 3, 4]));

    // First entry (no prev).
    let next = table.next_entry(None, false);
    assert_eq!(next.unwrap().0, Bytes::from(vec![1, 2, 3, 4]));

    // Last entry (no prev, reverse).
    let next = table.next_entry(None, true);
    assert_eq!(next.unwrap().0, Bytes::from(vec![1, 2, 4, 5]));
}

fn k4(v: u32) -> Bytes {
    Bytes::from(v.to_be_bytes().to_vec())
}

#[test]
fn test_promote_to_flat_fixed_len_basic() {
    let mut table = IndexTable::default();
    table.insert(k4(10), WalPosition::test_value(1));
    table.insert(k4(20), WalPosition::test_value(2));
    table.insert(k4(30), WalPosition::test_value(3));
    table.demote_data_modified_to_clean();

    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));

    assert!(table.data.is_empty());
    assert_eq!(table.flat_len(), 3);
    // Fixed-length format: 3*(4+12) = 48 bytes — key + WalPosition (kind packed in len)
    assert_eq!(table.flat.len(), 3 * (4 + WalPosition::LENGTH));

    assert_eq!(table.get(&k4(10)), Some(WalPosition::test_value(1)));
    assert_eq!(table.get(&k4(20)), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&k4(30)), Some(WalPosition::test_value(3)));
    assert_eq!(table.get(&k4(15)), None);
}

#[test]
fn test_promote_to_flat_fixed_len_next_entry() {
    let mut table = IndexTable::default();
    table.insert(k4(10), WalPosition::test_value(1));
    table.insert(k4(20), WalPosition::test_value(2));
    table.insert(k4(30), WalPosition::test_value(3));
    table.demote_data_modified_to_clean();
    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));

    // Forward from k4(10) → k4(20)
    let next = table.next_entry(Some(k4(10)), false).unwrap();
    assert_eq!(next.0, k4(20));
    assert_eq!(next.1, WalPosition::test_value(2));

    // Reverse from k4(30) → k4(20)
    let next = table.next_entry(Some(k4(30)), true).unwrap();
    assert_eq!(next.0, k4(20));
    assert_eq!(next.1, WalPosition::test_value(2));

    // First (no prev, forward)
    assert_eq!(table.next_entry(None, false).unwrap().0, k4(10));
    // Last (no prev, reverse)
    assert_eq!(table.next_entry(None, true).unwrap().0, k4(30));

    // Past end → None
    assert!(table.next_entry(Some(k4(30)), false).is_none());
    // Before start → None
    assert!(table.next_entry(Some(k4(10)), true).is_none());
}

#[test]
fn test_promote_to_flat_fixed_len_with_remove() {
    let mut table = IndexTable::default();
    table.insert(k4(10), WalPosition::test_value(1));
    table.insert(k4(20), WalPosition::test_value(2));
    table.demote_data_modified_to_clean();
    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    assert_eq!(table.flat_len(), 2);

    // Remove k4(10); tombstone stays in BTreeMap.
    table.remove(k4(10), WalPosition::test_value(5));
    assert_eq!(table.get(&k4(10)), Some(WalPosition::INVALID));

    // Add k4(30) and promote again.
    table.insert(k4(30), WalPosition::test_value(6));
    table.demote_data_modified_to_clean();
    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));

    // flat: [10]=Removed, [20]=Clean, [30]=Clean — Removed entry stays in flat.
    assert_eq!(table.flat_len(), 3);
    assert_eq!(table.get(&k4(10)), Some(WalPosition::INVALID));
    assert_eq!(table.get(&k4(20)), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&k4(30)), Some(WalPosition::test_value(6)));

    // next_entry returns the Removed tombstone for k4(10) (INVALID pos) so callers
    // can shadow the corresponding on-disk entry (DirtyUnloaded merge).
    let (key, pos) = table.next_entry(None, false).unwrap();
    assert_eq!(key, k4(10));
    assert_eq!(pos, WalPosition::INVALID);
    // Continuing past the tombstone yields k4(20).
    assert_eq!(table.next_entry(Some(k4(10)), false).unwrap().0, k4(20));
}

#[test]
fn test_next_entry_data_tombstone_shadows_live_flat() {
    // A live flat entry shadowed by a same-key `data` tombstone, before the
    // remove is re-promoted into flat. next_entry must surface the tombstone
    // (INVALID) and never the stale live flat position, in both directions.
    // This is the case the per-flat-candidate `data_get_latest` pre-filter
    // used to cover; the data-wins-ties merge covers it on its own.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    assert!(table.data.is_empty());
    assert_eq!(table.flat_len(), 3);

    // Tombstone [2] in `data`; flat still holds the live [2]@2 position.
    table.remove(vec![2].into(), WalPosition::test_value(10));
    assert_eq!(table.get(&[2]), Some(WalPosition::INVALID));

    // Forward: [1] live, then the [2] tombstone (INVALID, not [2]@2), then [3].
    let n = table.next_entry(Some(vec![1].into()), false).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::INVALID));
    let n = table.next_entry(Some(vec![2].into()), false).unwrap();
    assert_eq!(n, (Bytes::from(vec![3]), WalPosition::test_value(3)));

    // Reverse: [3] live, then the [2] tombstone, then [1].
    let n = table.next_entry(Some(vec![3].into()), true).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::INVALID));
    let n = table.next_entry(Some(vec![2].into()), true).unwrap();
    assert_eq!(n, (Bytes::from(vec![1]), WalPosition::test_value(1)));
}

#[test]
fn test_next_entry_at_remove_processed_vs_post_frontier() {
    // As-of view of a live flat [2] with a `data` remove layered on top. The
    // remove only shadows the flat entry once it is processed (offset below
    // the frontier); a post-frontier remove contributes nothing and the live
    // flat entry stays visible.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    table.remove(vec![2].into(), WalPosition::test_value(100));

    // Frontier above the remove@100: tombstone is processed, shadows flat [2].
    let lp = LastProcessed::new_test(200);
    let n = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::INVALID));
    let n = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::INVALID));

    // Frontier below the remove@100: tombstone is post-frontier and skipped,
    // so the live flat [2]@2 is the as-of view.
    let lp = LastProcessed::new_test(50);
    let n = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::test_value(2)));
    let n = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::test_value(2)));
}

#[test]
fn test_next_entry_consecutive_data_tombstones_over_flat() {
    // Several adjacent flat keys each shadowed by a same-key `data`
    // tombstone. The removed loop skipped all of them in a single call; the
    // tie-break merge surfaces exactly one tombstone (INVALID) per scan
    // step. Both must yield the same sequence: [1] live, [2]/[3]/[4]
    // INVALID, [5] live.
    let mut table = IndexTable::default();
    for k in 1u8..=5 {
        table.insert(vec![k].into(), WalPosition::test_value(k as u64));
    }
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    assert!(table.data.is_empty());
    table.remove(vec![2].into(), WalPosition::test_value(10));
    table.remove(vec![3].into(), WalPosition::test_value(11));
    table.remove(vec![4].into(), WalPosition::test_value(12));

    let mut prev: Option<Bytes> = None;
    let mut seen = Vec::new();
    while let Some((k, pos)) = table.next_entry(prev.clone(), false) {
        seen.push((k.as_ref().to_vec(), pos));
        prev = Some(k);
    }
    assert_eq!(
        seen,
        vec![
            (vec![1], WalPosition::test_value(1)),
            (vec![2], WalPosition::INVALID),
            (vec![3], WalPosition::INVALID),
            (vec![4], WalPosition::INVALID),
            (vec![5], WalPosition::test_value(5)),
        ]
    );
}

#[test]
fn test_next_entry_data_tombstone_with_other_live_data_key() {
    // The shadowing tombstone is NOT the nearest data candidate: a smaller
    // live data key wins the comparison first (non-tie ordering path), and
    // only at its own step does the tombstone tie with — and shadow — the
    // live flat entry. The stale flat [5]@5 must never surface.
    let mut table = IndexTable::default();
    table.insert(vec![5].into(), WalPosition::test_value(5));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    assert_eq!(table.flat_len(), 1);
    // Live data key [3] (< 5) and a tombstone shadowing flat [5].
    table.insert(vec![3].into(), WalPosition::test_value(20));
    table.remove(vec![5].into(), WalPosition::test_value(21));

    // Forward: live [3]@20 wins by ordering, then [5] tombstone (INVALID).
    let n = table.next_entry(None, false).unwrap();
    assert_eq!(n, (Bytes::from(vec![3]), WalPosition::test_value(20)));
    let n = table.next_entry(Some(vec![3].into()), false).unwrap();
    assert_eq!(n, (Bytes::from(vec![5]), WalPosition::INVALID));
    assert!(table.next_entry(Some(vec![5].into()), false).is_none());

    // Reverse: [5] tombstone first, then live [3]@20.
    let n = table.next_entry(None, true).unwrap();
    assert_eq!(n, (Bytes::from(vec![5]), WalPosition::INVALID));
    let n = table.next_entry(Some(vec![5].into()), true).unwrap();
    assert_eq!(n, (Bytes::from(vec![3]), WalPosition::test_value(20)));
}

#[test]
fn test_next_entry_at_processed_live_over_flat_ignores_post_frontier_tombstone() {
    // Key [2] in `data` carries a processed live position (@10) and a later
    // post-frontier tombstone (@100), layered over a live flat [2]@2.
    // As-of the frontier between them, the latest *processed* position is
    // the live @10 — it shadows flat [2]@2 and the tombstone does not count.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    table.insert(vec![2].into(), WalPosition::test_value(10));
    table.remove(vec![2].into(), WalPosition::test_value(100));

    // Frontier=50: latest processed at [2] is the live @10 (not flat @2,
    // not the post-frontier tombstone @100).
    let lp = LastProcessed::new_test(50);
    let n = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::test_value(10)));
    let n = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::test_value(10)));

    // Frontier=200: now the tombstone @100 is processed and is latest →
    // [2] is shadowed (INVALID).
    let lp = LastProcessed::new_test(200);
    let n = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::INVALID));
}

#[test]
fn test_promote_to_flat_modified_entries() {
    // promote_to_flat should promote Modified (dirty) entries too, not just Clean.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    // All entries are Modified (not yet flushed).
    assert_eq!(table.dirty_count(), 3);

    table.promote_to_flat(LastProcessed::new(u64::MAX));

    // BTreeMap should be completely empty: all entries moved to flat.
    assert!(table.data.is_empty());
    assert_eq!(table.flat_len(), 3);
    // Dirty count should include the flat dirty entries.
    assert_eq!(table.dirty_count(), 3);

    // Lookups still work.
    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(1)));
    assert_eq!(table.get(&[2]), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&[3]), Some(WalPosition::test_value(3)));
    assert_eq!(table.get(&[4]), None);

    // After clean_self, all dirty entries are cleaned.
    table.clean_self();
    assert_eq!(table.dirty_count(), 0);
    // Entries remain accessible.
    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(1)));
}

#[test]
fn test_promote_to_flat_mixed_clean_and_modified() {
    // promote_to_flat should handle a mix of Clean and Modified entries.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    // Make [1] and [3] clean; leave [2] modified.
    for k in [&[1u8][..], &[3u8][..]] {
        demote_latest_to_clean(&mut table, k);
    }

    table.promote_to_flat(LastProcessed::new(u64::MAX));

    assert!(table.data.is_empty());
    assert_eq!(table.flat_len(), 3);
    // Only [2] is dirty in flat.
    assert_eq!(table.dirty_count(), 1);

    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(1)));
    assert_eq!(table.get(&[2]), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&[3]), Some(WalPosition::test_value(3)));
}

#[test]
fn test_clean_self_drops_flat_shadowed_by_tombstone() {
    // Regression: a Removed tombstone in `data` must also erase the
    // matching flat entry, otherwise clean_self leaks a stale record.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // flat: [1]=Modified, data: empty
    assert_eq!(table.flat_len(), 1);

    table.remove(vec![1].into(), WalPosition::test_value(10));
    // flat: [1]=Modified, data: [1]=Removed (shadows flat)

    table.clean_self();

    assert!(table.get(&[1]).is_none());
    assert_eq!(table.flat_len(), 0);
    assert_eq!(table.dirty_count(), 0);
    assert_eq!(table.len(), 0);
}

#[test]
fn test_promote_to_flat_modified_with_remove() {
    // Removed entries stay in BTreeMap to shadow flat; Modified entries go to flat.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    // First promotion with Modified entries.
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    assert_eq!(table.flat_len(), 2);
    assert_eq!(table.dirty_count(), 2);

    // Delete [1] (Removed goes to BTreeMap) and add [3].
    table.remove(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![3].into(), WalPosition::test_value(5));
    // dirty_count: 2 (flat Modified) + 1 (Removed) + 1 (new Modified) = 4
    assert_eq!(table.dirty_count(), 4);

    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // flat: [1]=Removed, [2]=Modified, [3]=Modified — Removed entry stays in flat.
    assert_eq!(table.flat_len(), 3);
    assert_eq!(table.dirty_count(), 3);
    assert_eq!(table.get(&[1]), Some(WalPosition::INVALID)); // Removed → INVALID
    assert_eq!(table.get(&[2]), Some(WalPosition::test_value(2)));
    assert_eq!(table.get(&[3]), Some(WalPosition::test_value(5)));
}

// -----------------------------------------------------------------------
// Tests for flat interaction with other methods
// -----------------------------------------------------------------------

#[test]
fn test_into_data_after_promote() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // New entry added after promote stays in BTreeMap.
    table.insert(vec![3].into(), WalPosition::test_value(3));

    let data = table.into_data();
    assert_eq!(data.len(), 3);
    assert_eq!(data[&Bytes::from(vec![1])], WalPosition::test_value(1));
    assert_eq!(data[&Bytes::from(vec![2])], WalPosition::test_value(2));
    assert_eq!(data[&Bytes::from(vec![3])], WalPosition::test_value(3));
}

#[test]
fn test_iter_after_promote() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![3].into(), WalPosition::test_value(30));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // New entry between existing flat entries.
    table.insert(vec![2].into(), WalPosition::test_value(20));
    // Delete a flat entry via BTreeMap tombstone.
    table.remove(vec![3].into(), WalPosition::test_value(35));

    let items: Vec<_> = table.iter().collect();
    // [3] is Removed so excluded; [1] and [2] survive in order.
    assert_eq!(items.len(), 2);
    assert_eq!(
        items[0],
        (Bytes::from(vec![1]), WalPosition::test_value(10))
    );
    assert_eq!(
        items[1],
        (Bytes::from(vec![2]), WalPosition::test_value(20))
    );
}

#[test]
fn test_keys_after_promote() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![3].into(), WalPosition::test_value(30));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    table.insert(vec![2].into(), WalPosition::test_value(20));
    table.remove(vec![3].into(), WalPosition::test_value(35));

    let keys: Vec<_> = table.keys().collect();
    assert_eq!(keys, vec![Bytes::from(vec![1]), Bytes::from(vec![2])]);
}

#[test]
fn test_serialize_after_promote() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![3].into(), WalPosition::test_value(30));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // New entry after promote (in BTreeMap).
    table.insert(vec![2].into(), WalPosition::test_value(20));

    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = KeySpace::first();
    let ks = shape.ks(ks);
    let mut buf = BytesMut::new();
    table.serialize_index_entries(ks, &mut buf);
    let deserialized = IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()));
    assert_eq!(deserialized.get(&[1]), Some(WalPosition::test_value(10)));
    assert_eq!(deserialized.get(&[2]), Some(WalPosition::test_value(20)));
    assert_eq!(deserialized.get(&[3]), Some(WalPosition::test_value(30)));
    assert_eq!(deserialized.len(), 3);
}

#[test]
fn test_deserialize_preserves_tombstone() {
    // Regression: a tombstone round-tripped through serialize/deserialize
    // must decode back as a tombstone, not as a bogus live pointer.
    //
    // Pre-fix: `IndexWalPosition<P>::from_disk(INVALID)` produced
    // `len = u32::MAX`, and `encode_kind_in_len(u32::MAX, Removed=2)`
    // collided with the kind bits (top 2 bits of the encoded len were
    // both already set by len), so decode yielded kind byte 3 — which
    // `IndexEntryKind::from_u8` maps to `Clean` via its fallback arm.
    // The tombstone then surfaced as a live `{u64::MAX, 0x3FFF_FFFF}`
    // hit on read.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![2].into(), WalPosition::test_value(20));
    // Tombstone on key [2].
    table.remove(vec![2].into(), WalPosition::test_value(25));

    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = KeySpace::first();
    let ks = shape.ks(ks);

    let mut buf = BytesMut::new();
    table.serialize_index_entries(ks, &mut buf);
    let deserialized = IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()));

    assert_eq!(deserialized.get(&[1]), Some(WalPosition::test_value(10)));
    // A tombstone must surface as INVALID via get().
    assert_eq!(
        deserialized.get(&[2]),
        Some(WalPosition::INVALID),
        "tombstone failed to round-trip through serialize/deserialize"
    );
}

/// The zero-copy shortcut of `deserialize_fixed_size` is taken for a clean
/// fixed-size blob and not when the blob holds a tombstone (whose blob row
/// differs from its flat row, so it takes the decode-and-rebuild path).
#[test]
fn fixed_size_blob_load_is_zero_copy_only_without_tombstones() {
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::fixed(1),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = shape.ks(KeySpace::first());
    let load = |table: &IndexTable| {
        let mut buf = BytesMut::new();
        table.serialize_index_entries(ks, &mut buf);
        IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()))
    };

    let mut clean = IndexTable::default();
    clean.insert(vec![1].into(), WalPosition::test_value(10));
    clean.insert(vec![2].into(), WalPosition::test_value(20));
    let before = zero_copy_loads_for_test();
    let loaded = load(&clean);
    assert_eq!(zero_copy_loads_for_test(), before + 1);
    assert_eq!(loaded.get(&[1]), Some(WalPosition::test_value(10)));

    let mut with_tombstone = clean.clone();
    with_tombstone.remove(vec![2].into(), WalPosition::test_value(25));
    let before = zero_copy_loads_for_test();
    let loaded = load(&with_tombstone);
    assert_eq!(zero_copy_loads_for_test(), before, "tombstones rebuild");
    assert_eq!(loaded.get(&[2]), Some(WalPosition::INVALID));
}

#[test]
fn test_insert_ignores_disk_tombstone_for_ordering() {
    // A tombstone loaded from disk sits in `flat` with the INVALID
    // sentinel offset (u64::MAX). It must neither order a later write as
    // stale nor trip the flat ordering assert when that write lands.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.remove(vec![2].into(), WalPosition::test_value(25));

    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = shape.ks(KeySpace::first());
    let mut buf = BytesMut::new();
    table.serialize_index_entries(ks, &mut buf);
    let mut loaded = IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()));
    assert_eq!(loaded.get(&[2]), Some(WalPosition::INVALID));

    // Re-inserting the tombstoned key is the key's latest write and
    // shadows the tombstone.
    let reinsert = WalPosition::test_value(30);
    assert_eq!(loaded.insert(vec![2].into(), reinsert), WriteOrder::Latest);
    assert_eq!(loaded.get(&[2]), Some(reinsert));
    assert_eq!(
        loaded.iter().collect::<Vec<_>>(),
        vec![
            (Bytes::from(vec![1]), WalPosition::test_value(10)),
            (Bytes::from(vec![2]), reinsert),
        ]
    );
}

#[test]
fn test_stale_write_is_ordered_behind_newer_write() {
    // Two writers to one key applied out of WAL order: the later-applied
    // write at the lower offset is stale. It must not become the live
    // value, but every as-of view between the two offsets must see it.
    let key: Bytes = vec![1].into();
    let newer = WalPosition::test_value(30);
    let stale = WalPosition::test_value(10);
    let mut table = IndexTable::default();
    assert_eq!(table.insert(key.clone(), newer), WriteOrder::Latest);
    assert_eq!(table.insert(key.clone(), stale), WriteOrder::Stale);
    assert_eq!(table.len(), 1);
    assert_eq!(table.dirty_count(), 1);
    assert_eq!(table.get(&key), Some(newer));
    assert_eq!(table.get_at(&key, LastProcessed::new_test(20)), Some(stale));
    assert_eq!(table.get_at(&key, LastProcessed::new_test(31)), Some(newer));
    assert_eq!(table.get_at(&key, LastProcessed::new_test(10)), None);

    // A stale write between two recorded positions lands in the middle.
    let older = WalPosition::test_value(5);
    let mut table = IndexTable::default();
    assert_eq!(table.insert(key.clone(), older), WriteOrder::Latest);
    assert_eq!(table.insert(key.clone(), newer), WriteOrder::Latest);
    assert_eq!(table.insert(key.clone(), stale), WriteOrder::Stale);
    assert_eq!(table.get(&key), Some(newer));
    assert_eq!(table.get_at(&key, LastProcessed::new_test(6)), Some(older));
    assert_eq!(table.get_at(&key, LastProcessed::new_test(11)), Some(stale));
    assert_eq!(table.get_at(&key, LastProcessed::new_test(31)), Some(newer));

    // A stale remove is an as-of tombstone behind the newer write.
    let mut table = IndexTable::default();
    assert_eq!(table.insert(key.clone(), newer), WriteOrder::Latest);
    assert_eq!(table.remove(key.clone(), stale), WriteOrder::Stale);
    assert_eq!(table.get(&key), Some(newer));
    assert_eq!(
        table.get_at(&key, LastProcessed::new_test(20)),
        Some(WalPosition::INVALID)
    );
}

#[test]
fn test_unmerge_flushed_keeps_stale_position() {
    // A stale write recorded after the flush snapshot was taken is not in
    // the blob, so the unmerge must leave it in the overlay while removing
    // the flushed position below it.
    let key: Bytes = vec![1].into();
    let mut original = IndexTable::default();
    original.insert(key.clone(), WalPosition::test_value(5));
    original.insert(key.clone(), WalPosition::test_value(30));
    let mut live = original.clone();
    assert_eq!(
        live.insert(key.clone(), WalPosition::test_value(10)),
        WriteOrder::Stale
    );
    // Frontier 8: the flush covered position 5 only.
    live.unmerge_flushed(&original, LastProcessed::new_test(8));
    assert_eq!(live.get_at(&key, LastProcessed::new_test(8)), None);
    assert_eq!(
        live.get_at(&key, LastProcessed::new_test(11)),
        Some(WalPosition::test_value(10))
    );
    assert_eq!(live.get(&key), Some(WalPosition::test_value(30)));
}

#[test]
fn test_merge_dirty_keeps_disk_entries_in_flat() {
    // Regression: a tombstone read back from disk carries the INVALID
    // sentinel offset (u64::MAX). `merge_dirty_and_clean` must fold such
    // disk-derived `flat` entries into the merged `flat`, never into the
    // `data` overlay — the offset-based filters only reason about genuine
    // WAL offsets, so a sentinel-offset entry in `data` is misread as an
    // unprocessed post-frontier write and dropped by retain_processed,
    // resurrecting the value the tombstone shadows in a deeper level.
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = KeySpace::first();
    let ks = shape.ks(ks);

    // Build an on-disk blob holding a tombstone for [2], then round-trip it
    // so the tombstone decodes back as INVALID (offset u64::MAX) in `flat`.
    let mut on_disk = IndexTable::default();
    on_disk.insert(vec![1].into(), WalPosition::test_value(10));
    on_disk.remove(vec![2].into(), WalPosition::test_value(25));
    let mut buf = BytesMut::new();
    on_disk.serialize_index_entries(ks, &mut buf);
    let dirty = IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()));
    assert_eq!(dirty.get(&[2]), Some(WalPosition::INVALID));

    // Mirror the flusher's merge-flush path.
    let mut merged = IndexTable::default();
    merged.merge_dirty_and_clean(&dirty);

    // Invariant: no disk-derived (INVALID-offset) entry leaked into `data`.
    assert!(
        merged
            .data
            .values()
            .flatten()
            .all(|v| v.offset() != WalPosition::INVALID.offset()),
        "disk tombstone leaked into the data overlay"
    );
    assert!(
        !merged.data_contains_key(&[2]),
        "tombstone should live in flat"
    );

    // The offset filter must leave the disk tombstone untouched (it is in
    // flat), so the shadowed value stays deleted.
    merged.retain_processed(LastProcessed::new(1_000_000));
    assert_eq!(merged.get(&[1]), Some(WalPosition::test_value(10)));
    assert_eq!(
        merged.get(&[2]),
        Some(WalPosition::INVALID),
        "disk-origin tombstone was dropped (resurrection bug)"
    );
}

#[test]
fn test_next_entry_mixed_flat_and_btree() {
    let mut table = IndexTable::default();
    // [1], [3], [5] go to flat.
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![3].into(), WalPosition::test_value(30));
    table.insert(vec![5].into(), WalPosition::test_value(50));
    table.demote_data_modified_to_clean();
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // [2] and [4] stay in BTreeMap.
    table.insert(vec![2].into(), WalPosition::test_value(20));
    table.insert(vec![4].into(), WalPosition::test_value(40));

    // Forward: all 5 keys in sorted order.
    let mut prev = None;
    let expected_fwd = vec![
        (Bytes::from(vec![1]), WalPosition::test_value(10)),
        (Bytes::from(vec![2]), WalPosition::test_value(20)),
        (Bytes::from(vec![3]), WalPosition::test_value(30)),
        (Bytes::from(vec![4]), WalPosition::test_value(40)),
        (Bytes::from(vec![5]), WalPosition::test_value(50)),
    ];
    for expected in &expected_fwd {
        let entry = table.next_entry(prev, false).unwrap();
        assert_eq!(entry.0, expected.0);
        assert_eq!(entry.1, expected.1);
        prev = Some(entry.0);
    }
    assert!(table.next_entry(prev, false).is_none());

    // Reverse: all 5 keys in reverse sorted order.
    let mut prev = None;
    for expected in expected_fwd.iter().rev() {
        let entry = table.next_entry(prev, true).unwrap();
        assert_eq!(entry.0, expected.0);
        assert_eq!(entry.1, expected.1);
        prev = Some(entry.0);
    }
    assert!(table.next_entry(prev, true).is_none());
}

#[test]
fn test_merge_dirty_and_clean_with_flat() {
    // self: loaded index with [1, 2].
    let mut self_table = IndexTable::default();
    self_table.insert(vec![1].into(), WalPosition::test_value(10));
    self_table.insert(vec![2].into(), WalPosition::test_value(20));
    self_table.demote_data_modified_to_clean();

    // dirty: [2] updated, [3] new — promoted to flat.
    let mut dirty = IndexTable::default();
    dirty.insert(vec![2].into(), WalPosition::test_value(25));
    dirty.insert(vec![3].into(), WalPosition::test_value(35));
    dirty.promote_to_flat(LastProcessed::new(u64::MAX));

    self_table.merge_dirty_and_clean(&dirty);

    assert_eq!(self_table.get(&[1]), Some(WalPosition::test_value(10)));
    assert_eq!(self_table.get(&[2]), Some(WalPosition::test_value(25)));
    assert_eq!(self_table.get(&[3]), Some(WalPosition::test_value(35)));
}

#[test]
fn test_merge_dirty_and_clean_preserves_tombstones() {
    // Regression for two-level LSM: tombstones in `dirty` must survive
    // into the merged output so they shadow deeper-level entries in the
    // new L0. An earlier bug dropped tombstones when `self.flat.is_empty()`
    // — the common shape in any merge path where `self` is a freshly-built
    // overlay — causing phantom keys to resurrect from L1 under aggressive
    // promotion.

    // self: flat-empty shape (entries in `data`, flat empty).
    let mut self_table = IndexTable::default();
    self_table.insert(vec![1].into(), WalPosition::test_value(10));
    self_table.insert(vec![2].into(), WalPosition::test_value(20));
    self_table.demote_data_modified_to_clean();
    assert!(self_table.flat.is_empty());

    // dirty overlay: tombstone for [2], tombstone for [9] (no matching
    // entry in self — still must survive to shadow any deeper level).
    let mut dirty = IndexTable::default();
    dirty.remove(vec![2].into(), WalPosition::test_value(25));
    dirty.remove(vec![9].into(), WalPosition::test_value(35));

    self_table.merge_dirty_and_clean(&dirty);

    // Live entry untouched.
    assert_eq!(self_table.get(&[1]), Some(WalPosition::test_value(10)));
    // Tombstone preserved in-place of the live entry — get() yields INVALID.
    assert_eq!(self_table.get(&[2]), Some(WalPosition::INVALID));
    assert!(self_table.data_get_latest(&[2]).unwrap().is_removed());
    // Standalone tombstone preserved (would shadow a deeper-level entry).
    assert_eq!(self_table.get(&[9]), Some(WalPosition::INVALID));
    assert!(self_table.data_get_latest(&[9]).unwrap().is_removed());

    // clean_self() then strips tombstones — the deepest-level contract.
    self_table.clean_self();
    assert!(!self_table.data_contains_key(&[2]));
    assert!(!self_table.data_contains_key(&[9]));
}

#[test]
fn test_merge_dirty_no_clean_with_flat() {
    let mut self_table = IndexTable::default();
    self_table.insert(vec![1].into(), WalPosition::test_value(10));
    self_table.demote_data_modified_to_clean();

    let mut dirty = IndexTable::default();
    dirty.insert(vec![2].into(), WalPosition::test_value(20));
    dirty.insert(vec![3].into(), WalPosition::test_value(30));
    dirty.promote_to_flat(LastProcessed::new(u64::MAX));

    self_table.merge_dirty_no_clean(&dirty);

    assert_eq!(self_table.get(&[1]), Some(WalPosition::test_value(10)));
    assert_eq!(self_table.get(&[2]), Some(WalPosition::test_value(20)));
    assert_eq!(self_table.get(&[3]), Some(WalPosition::test_value(30)));
}

#[test]
fn test_unmerge_flushed_with_flat() {
    // original: [1, 2, 3] promoted to flat.
    let mut original = IndexTable::default();
    original.insert(vec![1].into(), WalPosition::test_value(2));
    original.insert(vec![2].into(), WalPosition::test_value(3));
    original.insert(vec![3].into(), WalPosition::test_value(4));
    original.promote_to_flat(LastProcessed::new(u64::MAX));

    // current: clone of original, plus new entries [4, 5] in BTreeMap.
    let mut current = original.clone();
    current.insert(vec![4].into(), WalPosition::test_value(5));
    current.insert(vec![5].into(), WalPosition::test_value(6));

    let len_before = current.len();
    current.unmerge_flushed(&original, LastProcessed::new_test(u64::MAX));
    let len_after = current.len();

    // [1, 2, 3] removed; [4, 5] remain.
    assert_eq!(len_before as i64 - len_after as i64, 3);
    assert!(current.get(&[1]).is_none());
    assert!(current.get(&[2]).is_none());
    assert!(current.get(&[3]).is_none());
    assert_eq!(current.get(&[4]), Some(WalPosition::test_value(5)));
    assert_eq!(current.get(&[5]), Some(WalPosition::test_value(6)));
}

#[test]
fn test_unmerge_flushed_self_promoted_original_not() {
    // Reproduces the promote_flat_job race: original's entries live in .data,
    // but by the time unmerge_flushed runs they have been promoted into self.flat.
    let mut original = IndexTable::default();
    original.insert(vec![1].into(), WalPosition::test_value(2));
    original.insert(vec![2].into(), WalPosition::test_value(3));
    original.insert(vec![3].into(), WalPosition::test_value(4));
    // original is NOT promoted — its entries still live in .data.
    assert!(original.flat.is_empty());

    // current was cloned from original, then promoted (simulating promote_flat_job),
    // then accepted a new write after promotion.
    let mut current = original.clone();
    current.promote_to_flat(LastProcessed::new(u64::MAX));
    assert!(current.data.is_empty());
    assert!(!current.flat.is_empty());
    current.insert(vec![4].into(), WalPosition::test_value(5));

    let len_before = current.len();
    current.unmerge_flushed(&original, LastProcessed::new_test(u64::MAX));
    let len_after = current.len();

    // [1, 2, 3] removed from self.flat; [4] remains in self.data.
    assert_eq!(len_before as i64 - len_after as i64, 3);
    assert!(current.get(&[1]).is_none());
    assert!(current.get(&[2]).is_none());
    assert!(current.get(&[3]).is_none());
    assert_eq!(current.get(&[4]), Some(WalPosition::test_value(5)));
    // The flushed entries must not continue to count as dirty.
    assert_eq!(current.dirty_count(), 1);
}

#[test]
fn test_unmerge_flushed_self_promoted_stale_flat_after_overwrite() {
    // original has K@pos1 in .data. self was promoted so K@pos1 is in self.flat,
    // then a newer write lands K@pos2 in self.data. unmerge_flushed must drop
    // the stale flat entry while leaving the newer data entry intact.
    let mut original = IndexTable::default();
    original.insert(vec![1].into(), WalPosition::test_value(2));
    original.insert(vec![2].into(), WalPosition::test_value(3));

    let mut current = original.clone();
    current.promote_to_flat(LastProcessed::new(u64::MAX));
    // Overwrite key [1] with a newer position in self.data.
    current.insert(vec![1].into(), WalPosition::test_value(10));

    current.unmerge_flushed(&original, LastProcessed::new_test(u64::MAX));

    // Key [1] still has its newer position; key [2] fully removed.
    assert_eq!(current.get(&[1]), Some(WalPosition::test_value(10)));
    assert!(current.get(&[2]).is_none());
    // No stale [1]@pos2 left behind in flat.
    assert_eq!(current.flat_binary_search(&[1]), None);
}

#[test]
fn test_unmerge_flushed_drops_disk_tombstone_from_flat() {
    // A disk tombstone in `flat` has offset u64::MAX, which the old frontier
    // gate read as "unprocessed" and kept. The position match drops it; the
    // post-flush read falls through to disk, so the drop is correct.
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = KeySpace::first();
    let ks = shape.ks(ks);

    // Round-trip a blob (live [1], tombstone [2]) so [2] lands in `flat` as
    // INVALID (offset u64::MAX).
    let mut on_disk = IndexTable::default();
    on_disk.insert(vec![1].into(), WalPosition::test_value(10));
    on_disk.remove(vec![2].into(), WalPosition::test_value(25));
    let mut buf = BytesMut::new();
    on_disk.serialize_index_entries(ks, &mut buf);
    let original = IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()));
    assert_eq!(original.get(&[2]), Some(WalPosition::INVALID));
    assert!(original.data.is_empty());

    // Snapshot + a concurrent write to a different key, so the flat side is
    // reconciled against original.flat (not short-circuited as same-shared).
    let mut current = original.clone();
    current.insert(vec![3].into(), WalPosition::test_value(40));

    // Real frontier well below u64::MAX, as in production.
    current.unmerge_flushed(&original, LastProcessed::new_test(1000));

    // Both flat entries unmerged; only the post-snapshot write survives.
    assert_eq!(current.get(&[1]), None);
    assert_eq!(current.get(&[2]), None);
    assert_eq!(current.get(&[3]), Some(WalPosition::test_value(40)));
    assert!(current.flat_binary_search(&[2]).is_none());
}

// -----------------------------------------------------------------------
// merge_into_flat — direct tests for the two-pass merge writer
// -----------------------------------------------------------------------

use super::flat::merge_into_flat;

/// Decode a flat buffer back to a Vec for assertion-friendly comparison.
fn decode_flat(flat: &Bytes, key_size: Option<usize>) -> Vec<(Vec<u8>, TaggedWalPosition)> {
    FlatIter::<WalPosition>::new(flat, key_size)
        .map(|(k, iwp)| (k.to_vec(), iwp))
        .collect()
}

fn iwp_modified(n: u64) -> TaggedWalPosition {
    TaggedWalPosition::new_modified(WalPosition::test_value(n))
}
fn iwp_clean(n: u64) -> TaggedWalPosition {
    TaggedWalPosition::new_clean(WalPosition::test_value(n))
}
fn iwp_removed(n: u64) -> TaggedWalPosition {
    TaggedWalPosition::new_removed(WalPosition::test_value(n))
}

#[test]
fn test_merge_into_flat_var_len_btree_only() {
    let flat = Bytes::default();
    let btree: DataOverlay = data_overlay([
        (vec![1].into(), iwp_modified(1)),
        (vec![2, 5].into(), iwp_clean(2)),
        (vec![9].into(), iwp_modified(3)),
    ]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    assert_eq!(dirty, 2);
    let entries = decode_flat(&new_flat, None);
    assert_eq!(
        entries,
        vec![
            (vec![1], iwp_modified(1)),
            (vec![2, 5], iwp_clean(2)),
            (vec![9], iwp_modified(3)),
        ]
    );

    // Exact size: header (4 + 4*n) + per-entry (14 + key_len).
    let expected = 4 + 4 * 3 + (14 + 1) + (14 + 2) + (14 + 1);
    assert_eq!(new_flat.len(), expected);
}

#[test]
fn test_merge_into_flat_var_len_flat_only() {
    // Build a flat buffer via promote_to_flat, then call merge_into_flat with empty btree.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();
    let btree: DataOverlay = DataOverlay::<WalPosition>::new();

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    // All three flat entries are Modified.
    assert_eq!(dirty, 3);
    // Output equals input bytes (same entries, same order, same encoding).
    assert_eq!(new_flat.as_ref(), flat.as_ref());
}

#[test]
fn test_merge_into_flat_var_len_btree_overrides_flat() {
    // flat: [1]=Modified@1, [3]=Modified@3
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();

    // btree: [1]=Modified@10 (overrides flat), [2]=Modified@2 (new)
    let btree: DataOverlay = data_overlay([
        (vec![1].into(), iwp_modified(10)),
        (vec![2].into(), iwp_modified(2)),
    ]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    // 3 emitted entries, all dirty (Modified).
    assert_eq!(dirty, 3);
    let entries = decode_flat(&new_flat, None);
    assert_eq!(
        entries,
        vec![
            (vec![1], iwp_modified(10)), // btree wins
            (vec![2], iwp_modified(2)),
            (vec![3], iwp_modified(3)),
        ]
    );

    // Exact size: 3 entries with 1-byte keys each.
    let expected = 4 + 4 * 3 + 3 * (14 + 1);
    assert_eq!(new_flat.len(), expected);
}

#[test]
fn test_merge_into_flat_var_len_interleaved() {
    // flat: [1], [4], [7]   btree: [2], [5], [8]
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![4].into(), WalPosition::test_value(4));
    table.insert(vec![7].into(), WalPosition::test_value(7));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();

    let btree: DataOverlay = data_overlay([
        (vec![2].into(), iwp_clean(2)),
        (vec![5].into(), iwp_clean(5)),
        (vec![8].into(), iwp_clean(8)),
    ]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    // 3 flat dirty (Modified) + 0 btree dirty (Clean) = 3.
    assert_eq!(dirty, 3);
    let keys: Vec<Vec<u8>> = decode_flat(&new_flat, None)
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(
        keys,
        vec![vec![1], vec![2], vec![4], vec![5], vec![7], vec![8]]
    );
}

#[test]
fn test_merge_into_flat_var_len_btree_removed_overrides_flat_modified() {
    // flat: [1]=Modified, [2]=Modified. btree marks [1] as Removed.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();
    let btree: DataOverlay = data_overlay([(vec![1].into(), iwp_removed(10))]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    // Modified [2] from flat + Removed [1] from btree = 2 dirty.
    assert_eq!(dirty, 2);
    let entries = decode_flat(&new_flat, None);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, vec![1]);
    assert_eq!(entries[0].1.kind, IndexEntryKind::Removed);
    assert_eq!(entries[0].1.offset, WalPosition::test_value(10).offset());
    assert_eq!(entries[1].0, vec![2]);
    assert_eq!(entries[1].1.kind, IndexEntryKind::Modified);
}

#[test]
fn test_merge_into_flat_var_len_preserves_flat_tombstone() {
    // Promote a tombstone into flat (insert → promote → remove → promote).
    // The standalone Removed entry must survive a subsequent merge with
    // an empty btree — needed for L0/L1 LSM where a tombstone shadows a
    // live entry in the lower level.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    table.remove(vec![1].into(), WalPosition::test_value(10));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // flat now has [1]=Removed, [2]=Modified.
    let flat = table.flat.clone();
    // Sanity: flat really has the tombstone encoded.
    let pre = decode_flat(&flat, None);
    assert_eq!(pre.len(), 2);
    assert_eq!(pre[0].1.kind, IndexEntryKind::Removed);

    // Merge with empty btree — Removed must round-trip unchanged.
    let (new_flat, dirty) = merge_into_flat::<WalPosition>(
        &flat,
        None,
        &DataOverlay::<WalPosition>::new(),
        LastProcessed::new(u64::MAX),
    );
    assert_eq!(dirty, 2); // Modified + Removed both dirty.
    let entries = decode_flat(&new_flat, None);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, vec![1]);
    assert_eq!(entries[0].1.kind, IndexEntryKind::Removed);
    assert_eq!(entries[1].0, vec![2]);
    assert_eq!(entries[1].1.kind, IndexEntryKind::Modified);
    // Byte-identical: same entries through encode → decode → encode.
    assert_eq!(new_flat.as_ref(), flat.as_ref());
}

#[test]
fn test_merge_into_flat_var_len_btree_modified_overrides_flat_removed() {
    // Re-insertion case: flat has [1]=Removed, btree has [1]=Modified.
    // btree wins, the resulting entry must be Modified, not Removed.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    table.remove(vec![1].into(), WalPosition::test_value(10));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();

    let btree: DataOverlay = data_overlay([(vec![1].into(), iwp_modified(20))]);
    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    assert_eq!(dirty, 1);
    let entries = decode_flat(&new_flat, None);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1.kind, IndexEntryKind::Modified);
    assert_eq!(entries[0].1.offset, WalPosition::test_value(20).offset());
}

#[test]
fn test_merge_into_flat_fixed_len_preserves_flat_tombstone() {
    // Same as the var-len tombstone-preservation test, but for fixed-len keys.
    let mut table = IndexTable::default();
    table.insert(k4(10), WalPosition::test_value(1));
    table.insert(k4(20), WalPosition::test_value(2));
    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    table.remove(k4(10), WalPosition::test_value(50));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();

    let (new_flat, dirty) = merge_into_flat::<WalPosition>(
        &flat,
        Some(4),
        &DataOverlay::<WalPosition>::new(),
        LastProcessed::new(u64::MAX),
    );
    assert_eq!(dirty, 2);
    let entries = decode_flat(&new_flat, Some(4));
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, k4(10).to_vec());
    assert_eq!(entries[0].1.kind, IndexEntryKind::Removed);
    assert_eq!(entries[1].0, k4(20).to_vec());
    assert_eq!(entries[1].1.kind, IndexEntryKind::Modified);
    // Byte-identical round-trip.
    assert_eq!(new_flat.as_ref(), flat.as_ref());
}

#[test]
fn test_merge_into_flat_empty_inputs() {
    let flat = Bytes::default();
    let btree: DataOverlay = DataOverlay::<WalPosition>::new();
    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    assert!(new_flat.is_empty());
    assert_eq!(dirty, 0);
}

#[test]
fn test_merge_into_flat_fixed_len_btree_overrides_flat() {
    // flat with two fixed-len keys.
    let mut table = IndexTable::default();
    table.insert(k4(10), WalPosition::test_value(10));
    table.insert(k4(30), WalPosition::test_value(30));
    table.demote_data_modified_to_clean();
    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();

    // btree overrides k4(10), inserts k4(20).
    let btree: DataOverlay =
        data_overlay([(k4(10), iwp_modified(100)), (k4(20), iwp_modified(20))]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, Some(4), &btree, LastProcessed::new(u64::MAX));
    // 2 btree Modified + 0 flat dirty (clean) = 2.
    assert_eq!(dirty, 2);
    let entries = decode_flat(&new_flat, Some(4));
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].0, k4(10).to_vec());
    assert_eq!(entries[0].1, iwp_modified(100)); // btree wins
    assert_eq!(entries[1].0, k4(20).to_vec());
    assert_eq!(entries[1].1, iwp_modified(20));
    assert_eq!(entries[2].0, k4(30).to_vec());
    assert_eq!(entries[2].1, iwp_clean(30));

    // Exact size: 3 entries × (4 + WalPosition::LENGTH).
    assert_eq!(new_flat.len(), 3 * (4 + WalPosition::LENGTH));
}

#[test]
fn test_merge_into_flat_fixed_len_btree_only() {
    let flat = Bytes::default();
    let btree: DataOverlay = data_overlay([
        (k4(1), iwp_modified(1)),
        (k4(2), iwp_clean(2)),
        (k4(3), iwp_removed(3)),
    ]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, Some(4), &btree, LastProcessed::new(u64::MAX));
    // Modified + Removed = 2 dirty (Clean is not dirty).
    assert_eq!(dirty, 2);
    let entries = decode_flat(&new_flat, Some(4));
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].1.kind, IndexEntryKind::Modified);
    assert_eq!(entries[1].1.kind, IndexEntryKind::Clean);
    assert_eq!(entries[2].1.kind, IndexEntryKind::Removed);
    assert_eq!(new_flat.len(), 3 * (4 + WalPosition::LENGTH));
}

#[test]
fn test_merge_into_flat_fixed_len_flat_only() {
    let mut table = IndexTable::default();
    table.insert(k4(10), WalPosition::test_value(10));
    table.insert(k4(20), WalPosition::test_value(20));
    table.key_size = Some(4);
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    let flat = table.flat.clone();

    let (new_flat, dirty) = merge_into_flat::<WalPosition>(
        &flat,
        Some(4),
        &DataOverlay::<WalPosition>::new(),
        LastProcessed::new(u64::MAX),
    );
    // Both flat entries are Modified.
    assert_eq!(dirty, 2);
    // Byte-identical: same entries, same order.
    assert_eq!(new_flat.as_ref(), flat.as_ref());
}

#[test]
fn test_merge_into_flat_var_len_dirty_count_mixed() {
    // flat: [1]=Clean, [2]=Modified, [3]=Removed
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(1));
    table.insert(vec![2].into(), WalPosition::test_value(2));
    table.insert(vec![3].into(), WalPosition::test_value(3));
    // Demote [1] to Clean. Then add a Removed@3 position for [3] — it
    // coexists with the prior Modified@3 position in the key's list, and
    // since `Removed > Modified` under the derived IWP ordering, the
    // Removed entry wins as the latest for [3].
    demote_latest_to_clean(&mut table, &[1]);
    table.data_insert_sorted(Bytes::from(vec![3]), iwp_removed(3));
    table.promote_to_flat(LastProcessed::new(u64::MAX));
    // flat now: [1]=Clean, [2]=Modified, [3]=Removed.
    let flat = table.flat.clone();

    // data set: [4]=Clean (overrides nothing), [2]=Modified@20 (overrides [2])
    let data: DataOverlay = data_overlay([
        (vec![2].into(), iwp_modified(20)),
        (vec![4].into(), iwp_clean(4)),
    ]);

    let (new_flat, dirty) =
        merge_into_flat::<WalPosition>(&flat, None, &data, LastProcessed::new(u64::MAX));
    // Emitted: [1]=Clean, [2]=Modified(btree-overrides), [3]=Removed, [4]=Clean.
    // Dirty: Modified + Removed = 2.
    assert_eq!(dirty, 2);
    let entries = decode_flat(&new_flat, None);
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[0].1.kind, IndexEntryKind::Clean);
    assert_eq!(entries[1].1.kind, IndexEntryKind::Modified);
    assert_eq!(entries[1].1.offset, WalPosition::test_value(20).offset());
    assert_eq!(entries[2].1.kind, IndexEntryKind::Removed);
    assert_eq!(entries[3].1.kind, IndexEntryKind::Clean);
}

#[test]
fn test_merge_into_flat_var_len_size_with_varying_key_lengths() {
    // Verify exact buffer size for keys of different lengths.
    let flat = Bytes::default();
    let btree: DataOverlay = data_overlay([
        (vec![1].into(), iwp_modified(1)),
        (vec![2, 3].into(), iwp_modified(2)),
        (vec![4, 5, 6].into(), iwp_modified(3)),
        (vec![7, 8, 9, 10, 11].into(), iwp_modified(4)),
    ]);

    let (new_flat, _) =
        merge_into_flat::<WalPosition>(&flat, None, &btree, LastProcessed::new(u64::MAX));
    // header: 4 + 4*4 = 20
    // entries: (14+1) + (14+2) + (14+3) + (14+5) = 15+16+17+19 = 67
    assert_eq!(new_flat.len(), 20 + 67);
}

// -----------------------------------------------------------------------
// Multi-position-per-key behaviour
//
// The `data` map holds several `IndexWalPosition<P>` values per key (the key's
// ordered position list). Observers must dedupe to the latest IWP per key
// (the list's last element — the largest under derived `(offset, len, kind)`
// ordering, where `Removed > Modified > Clean`). The tests below exercise
// scenarios reachable when a key is written more than once before a
// promote drains it.
// -----------------------------------------------------------------------

#[test]
fn test_multi_position_get_iter_keys_len_dedup() {
    // Two writes to the same key without an intervening promote: every
    // observer must see exactly one logical entry (the latest position).
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![1].into(), WalPosition::test_value(20));

    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(20)));
    assert_eq!(table.len(), 1);
    assert_eq!(table.dirty_count(), 1);
    assert_eq!(table.total_key_bytes(), 1);

    let items: Vec<_> = table.iter().collect();
    assert_eq!(
        items,
        vec![(Bytes::from(vec![1]), WalPosition::test_value(20))]
    );
    let keys: Vec<_> = table.keys().collect();
    assert_eq!(keys, vec![Bytes::from(vec![1])]);
}

#[test]
fn test_multi_position_next_entry_skips_older_for_same_key() {
    // Forward/backward traversal must yield one tuple per key, not one
    // per stored position. Key [2] has two positions; both directions
    // must surface only the latest (@30) and then move on.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![2].into(), WalPosition::test_value(20));
    table.insert(vec![2].into(), WalPosition::test_value(30));
    table.insert(vec![3].into(), WalPosition::test_value(40));

    // Forward.
    let n = table.next_entry(Some(vec![1].into()), false).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::test_value(30)));
    let n = table.next_entry(Some(vec![2].into()), false).unwrap();
    assert_eq!(n, (Bytes::from(vec![3]), WalPosition::test_value(40)));

    // Reverse.
    let n = table.next_entry(Some(vec![3].into()), true).unwrap();
    assert_eq!(n, (Bytes::from(vec![2]), WalPosition::test_value(30)));
    let n = table.next_entry(Some(vec![2].into()), true).unwrap();
    assert_eq!(n, (Bytes::from(vec![1]), WalPosition::test_value(10)));
}

#[test]
fn test_next_entry_at_returns_latest_processed_position() {
    // Key [2] carries a processed (@10) and a post-frontier (@100) position.
    // As-of frontier=50, both directions must surface the latest *processed*
    // position (@10), never the post-frontier one.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(5));
    table.insert(vec![2].into(), WalPosition::test_value(10));
    table.insert(vec![2].into(), WalPosition::test_value(100));
    table.insert(vec![3].into(), WalPosition::test_value(40));
    let lp = LastProcessed::new_test(50);

    let fwd = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    assert_eq!(fwd, (Bytes::from(vec![2]), WalPosition::test_value(10)));
    let rev = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(rev, (Bytes::from(vec![2]), WalPosition::test_value(10)));
    assert_eq!(table.get_at(&[2], lp), Some(WalPosition::test_value(10)));
}

#[test]
fn test_next_entry_at_skips_key_with_only_post_frontier_positions() {
    // Key [2]'s positions are all post-frontier (@100, @200). As-of
    // frontier=50 it must be skipped entirely; iteration lands on the next
    // processed key in each direction.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(5));
    table.insert(vec![2].into(), WalPosition::test_value(100));
    table.insert(vec![2].into(), WalPosition::test_value(200));
    table.insert(vec![3].into(), WalPosition::test_value(40));
    let lp = LastProcessed::new_test(50);

    let fwd = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    assert_eq!(fwd, (Bytes::from(vec![3]), WalPosition::test_value(40)));
    let rev = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(rev, (Bytes::from(vec![1]), WalPosition::test_value(5)));
    assert_eq!(table.get_at(&[2], lp), None);
}

#[test]
fn test_next_entry_at_forward_reverse_agree_on_within_group_selection() {
    // Key [2] has three positions @10/@20/@30. Forward selects the last
    // tuple below the frontier; reverse selects the first one descending.
    // Both must resolve to the same latest-processed position.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(5));
    table.insert(vec![2].into(), WalPosition::test_value(10));
    table.insert(vec![2].into(), WalPosition::test_value(20));
    table.insert(vec![2].into(), WalPosition::test_value(30));
    table.insert(vec![3].into(), WalPosition::test_value(40));

    // frontier=25: @10,@20 processed, @30 post-frontier → latest processed @20.
    let lp = LastProcessed::new_test(25);
    let fwd = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    let rev = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(fwd, (Bytes::from(vec![2]), WalPosition::test_value(20)));
    assert_eq!(rev, (Bytes::from(vec![2]), WalPosition::test_value(20)));

    // frontier=1000: all processed → latest processed @30.
    let lp = LastProcessed::new_test(1000);
    let fwd = table
        .next_entry_at(Some(vec![1].into()), false, lp)
        .unwrap();
    let rev = table.next_entry_at(Some(vec![3].into()), true, lp).unwrap();
    assert_eq!(fwd, (Bytes::from(vec![2]), WalPosition::test_value(30)));
    assert_eq!(rev, (Bytes::from(vec![2]), WalPosition::test_value(30)));
}

#[test]
fn test_promote_to_flat_unprocessed_latest_keeps_all_positions() {
    // User contract: when the latest position for a key is unprocessed,
    // the whole key (every position) remains in `data`. The older
    // processed position must NOT be promoted standalone — that would
    // leave a stale flat entry shadowed by a newer in-memory write.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![1].into(), WalPosition::test_value(100));

    // last_processed = 50: @10 processed, @100 unprocessed.
    table.promote_to_flat(LastProcessed::new(50));

    assert_eq!(table.flat_len(), 0);
    // Both positions for [1] are retained (the whole key stays in `data`).
    assert_eq!(table.data.get([1].as_ref()).map(|p| p.len()), Some(2));
    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(100)));
}

#[test]
fn test_apply_update_on_multi_position_replaces_latest() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![1].into(), WalPosition::test_value(20));

    // apply_update sees the latest (@20), rewrites it to @25.
    table.apply_update(&[1], |iwp| {
        iwp.replace_wal_position(WalPosition::test_value(25));
    });

    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(25)));
    // The older @10 still occupies a slot; the @20 position is gone and
    // replaced by @25.
    let offsets: Vec<u64> = table
        .data
        .get([1].as_ref())
        .unwrap()
        .iter()
        .map(|v| v.offset)
        .collect();
    assert_eq!(offsets, vec![10, 25]);
}

#[test]
fn test_clean_self_modified_then_removed_drops_key() {
    // data = [(K, Modified@10), (K, Removed@20)]. Latest is Removed →
    // clean_self drops the entire key (both tuples), no orphan left.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.remove(vec![1].into(), WalPosition::test_value(20));

    table.clean_self();

    assert_eq!(table.get(&[1]), None);
    assert!(table.is_empty());
    assert_eq!(table.dirty_count(), 0);
}

#[test]
fn test_clean_self_two_modified_collapses_to_single_clean() {
    // data = [(K, M@10), (K, M@20)]. clean_self collapses to exactly one
    // Clean tuple at @20 (the latest). The older @10 must be discarded.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![1].into(), WalPosition::test_value(20));

    table.clean_self();

    let entries: Vec<_> = table.data_iter_latest().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(table.data.get([1].as_ref()).map(|p| p.len()), Some(1));
    assert_eq!(entries[0].1.offset, 20);
    assert!(entries[0].1.is_clean());
    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(20)));
    assert_eq!(table.dirty_count(), 0);
}

#[test]
fn test_unmerge_flushed_keeps_newer_position_added_after_snapshot() {
    // original snapshot: [K@10]. After cloning, self adds K@20.
    // unmerge_flushed must drop the snapshotted @10 (it's been flushed)
    // and leave the post-snapshot @20 intact.
    let mut original = IndexTable::default();
    original.insert(vec![1].into(), WalPosition::test_value(10));

    let mut current = original.clone();
    current.insert(vec![1].into(), WalPosition::test_value(20));

    current.unmerge_flushed(&original, LastProcessed::new_test(u64::MAX));

    assert_eq!(current.get(&[1]), Some(WalPosition::test_value(20)));
    // One position remains for [1] (the post-snapshot @20).
    assert_eq!(current.data.get([1].as_ref()).map(|p| p.len()), Some(1));
}

#[test]
fn test_merge_dirty_folds_every_position_per_key() {
    // dirty.data has multi-position state for [1]; merge_dirty must fold
    // every position, not just the latest — the flush path runs its
    // per-position `retain_processed` frontier filter on the merged table,
    // and a latest-per-key collapse here would hide below-frontier
    // positions from it (checkpoint staleness, issue #123). `get` still
    // resolves to the latest position.
    let mut self_table = IndexTable::default();
    self_table.insert(vec![1].into(), WalPosition::test_value(5));
    self_table.demote_data_modified_to_clean();

    let mut dirty = IndexTable::default();
    dirty.insert(vec![1].into(), WalPosition::test_value(10));
    dirty.insert(vec![1].into(), WalPosition::test_value(20));

    self_table.merge_dirty_and_clean(&dirty);

    assert_eq!(self_table.get(&[1]), Some(WalPosition::test_value(20)));
    // All three positions coexist for [1]: the base @5 plus both dirty
    // positions — the below-latest @10 must survive the merge.
    assert_eq!(self_table.data.get([1].as_ref()).map(|p| p.len()), Some(3));
}

#[test]
fn test_merge_dirty_keeps_flat_entry_under_overlay_key() {
    // A key promoted into the overlay's `flat` and then overwritten in
    // `data` above the frontier: the merge must keep the `flat` entry
    // (the as-of value) beneath the overlay position, on both the flush
    // path (`_and_clean`) and the load path (`_no_clean`). [1] has an
    // older base entry that must not win; [2] has none.
    let frontier = LastProcessed::new(25);
    let mut base = IndexTable::default();
    base.insert(vec![1].into(), WalPosition::test_value(10));
    base.demote_data_modified_to_clean();
    base.promote_to_flat(LastProcessed::new(u64::MAX));

    let mut dirty = IndexTable::default();
    dirty.insert(vec![1].into(), WalPosition::test_value(20));
    dirty.insert(vec![2].into(), WalPosition::test_value(21));
    dirty.promote_to_flat(frontier);
    dirty.insert(vec![1].into(), WalPosition::test_value(30));
    dirty.insert(vec![2].into(), WalPosition::test_value(31));
    assert!(dirty.data_contains_key(&[1]) && dirty.data_contains_key(&[2]));
    assert_eq!(
        dirty.get_at(&[1], frontier),
        Some(WalPosition::test_value(20))
    );

    let mut merged = base.clone();
    merged.merge_dirty_and_clean(&dirty);
    assert_eq!(merged.get(&[1]), Some(WalPosition::test_value(30)));
    assert_eq!(merged.get(&[2]), Some(WalPosition::test_value(31)));
    assert_eq!(
        merged.get_at(&[1], frontier),
        Some(WalPosition::test_value(20))
    );
    assert_eq!(
        merged.get_at(&[2], frontier),
        Some(WalPosition::test_value(21))
    );
    // The flusher's frontier filter then drops the overlay positions, and
    // the blob serializes the `flat` entries.
    merged.retain_processed(frontier);
    assert_eq!(
        merged.iter_with_tombstones().collect::<Vec<_>>(),
        vec![
            (Bytes::from(vec![1]), WalPosition::test_value(20)),
            (Bytes::from(vec![2]), WalPosition::test_value(21)),
        ]
    );

    let mut loaded = base;
    loaded.merge_dirty_no_clean(&dirty);
    assert_eq!(loaded.get(&[1]), Some(WalPosition::test_value(30)));
    assert_eq!(
        loaded.get_at(&[1], frontier),
        Some(WalPosition::test_value(20))
    );
    assert_eq!(
        loaded.get_at(&[2], frontier),
        Some(WalPosition::test_value(21))
    );
    // Both sides stay dirty on the load path and are counted as the
    // overlay counted them.
    assert_eq!(loaded.dirty_count(), dirty.dirty_count());
}

#[test]
fn test_serialize_round_trip_with_multi_position_data() {
    // Serialization must dedupe to latest-per-key. After a round trip
    // the deserialized table holds one entry per key.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![1].into(), WalPosition::test_value(20));
    table.insert(vec![2].into(), WalPosition::test_value(30));

    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = KeySpace::first();
    let ks = shape.ks(ks);
    let mut buf = BytesMut::new();
    table.serialize_index_entries(ks, &mut buf);
    let deserialized = IndexTable::deserialize_index_entries(ks, Bytes::from(buf.freeze()));

    assert_eq!(deserialized.get(&[1]), Some(WalPosition::test_value(20)));
    assert_eq!(deserialized.get(&[2]), Some(WalPosition::test_value(30)));
    assert_eq!(deserialized.len(), 2);
}

#[test]
fn test_compact_with_drops_all_positions_for_not_retained_key() {
    // Regression: previously the per-tuple `retain` predicate kept every
    // `Removed` tuple unconditionally, so dropping a key whose multi-
    // position state interleaved a tombstone left an orphan tombstone
    // behind that would shadow deeper levels. Per-key `retain` drops
    // every tuple for the key together.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.remove(vec![1].into(), WalPosition::test_value(20));
    table.insert(vec![1].into(), WalPosition::test_value(30));
    table.insert(vec![2].into(), WalPosition::test_value(40));

    // Pre-compact: [1] has a live latest (Modified@30).
    assert_eq!(table.get(&[1]), Some(WalPosition::test_value(30)));

    // Compactor drops [1], keeps [2].
    table.compact_with(|iter| {
        let mut s = HashSet::new();
        for k in iter {
            if k.as_ref() == [2u8].as_ref() {
                s.insert(k.clone());
            }
        }
        s
    });

    // [1] must be completely gone — not an INVALID tombstone shadowing L1.
    assert_eq!(table.get(&[1]), None);
    assert!(!table.data_contains_key(&[1]));
    // [2] retained.
    assert_eq!(table.get(&[2]), Some(WalPosition::test_value(40)));
}

#[test]
fn test_compact_with_preserves_tombstone_when_latest_is_removed() {
    // The complement of the regression above: if the latest IS a
    // tombstone, the key (with every position) must be kept so the
    // tombstone can shadow deeper levels.
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.remove(vec![1].into(), WalPosition::test_value(20));
    // Latest for [1] is Removed.

    // Compactor wouldn't see [1] (filtered as removed). Pass empty retain set.
    table.compact_with(|_| HashSet::new());

    // Tombstone preserved (latest still Removed).
    assert_eq!(table.get(&[1]), Some(WalPosition::INVALID));
    assert!(table.data_get_latest(&[1]).unwrap().is_removed());
}

#[test]
fn test_into_data_dedupes_multi_position() {
    let mut table = IndexTable::default();
    table.insert(vec![1].into(), WalPosition::test_value(10));
    table.insert(vec![1].into(), WalPosition::test_value(20));
    table.insert(vec![2].into(), WalPosition::test_value(30));

    let data = table.into_data();
    assert_eq!(data.len(), 2);
    assert_eq!(data[&Bytes::from(vec![1])], WalPosition::test_value(20));
    assert_eq!(data[&Bytes::from(vec![2])], WalPosition::test_value(30));
}
