use super::*;
use crate::index::index_format::test::*;
use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeyType};
use crate::wal::position::LastProcessed;
use minibytes::Bytes;

#[test]
fn test_varlen_index_lookup_and_roundtrip() {
    let metrics = Metrics::new();
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);

    let mut index = IndexTable::default();
    // Empty key
    index.insert(Bytes::from(vec![]), WalPosition::test_value(1));
    // Single-byte keys spread across the key space (ensures multiple micro-cells)
    for b in 0u8..=255 {
        index.insert(Bytes::from(vec![b]), WalPosition::test_value(b as u64 + 10));
    }
    // Multi-byte keys
    index.insert(
        Bytes::from(vec![0, 1, 2, 3, 4]),
        WalPosition::test_value(300),
    );
    index.insert(
        Bytes::from(vec![255, 255, 255]),
        WalPosition::test_value(400),
    );

    let serialized = LookupHeaderIndex.clean_serialize_index(&mut index, ks);

    // Lookup present keys
    assert_eq!(
        Some(WalPosition::test_value(1)),
        LookupHeaderIndex.lookup_unloaded::<WalPosition>(ks, &serialized, &[], &metrics),
    );
    for b in 0u8..=255 {
        assert_eq!(
            Some(WalPosition::test_value(b as u64 + 10)),
            LookupHeaderIndex.lookup_unloaded::<WalPosition>(ks, &serialized, &[b], &metrics),
            "lookup failed for key [{b}]",
        );
    }
    assert_eq!(
        Some(WalPosition::test_value(300)),
        LookupHeaderIndex.lookup_unloaded::<WalPosition>(
            ks,
            &serialized,
            &[0, 1, 2, 3, 4],
            &metrics
        ),
    );
    assert_eq!(
        Some(WalPosition::test_value(400)),
        LookupHeaderIndex.lookup_unloaded::<WalPosition>(
            ks,
            &serialized,
            &[255, 255, 255],
            &metrics
        ),
    );

    // Lookup absent keys
    assert_eq!(
        None,
        LookupHeaderIndex.lookup_unloaded::<WalPosition>(ks, &serialized, &[0, 99], &metrics),
    );
    assert_eq!(
        None,
        LookupHeaderIndex.lookup_unloaded::<WalPosition>(ks, &serialized, &[1, 2, 3], &metrics),
    );

    // Deserialize and verify round-trip
    let deserialized = LookupHeaderIndex.deserialize_index(ks, serialized);
    assert_eq!(Some(WalPosition::test_value(1)), deserialized.get(&[]));
    for b in 0u8..=255 {
        assert_eq!(
            Some(WalPosition::test_value(b as u64 + 10)),
            deserialized.get(&[b]),
            "deserialized lookup failed for key [{b}]",
        );
    }
    assert_eq!(
        Some(WalPosition::test_value(300)),
        deserialized.get(&[0, 1, 2, 3, 4]),
    );
    assert_eq!(
        Some(WalPosition::test_value(400)),
        deserialized.get(&[255, 255, 255]),
    );
    assert_eq!(None, deserialized.get(&[0, 99]));
}

/// With `keep_tombstones`, a tombstone below the floor stays and keeps
/// shadowing the promoted (flagged) value it hides in flat, and a value
/// below the floor turns into a tombstone, so it too keeps the older
/// promoted value hidden. Without it, both go like any entry below the
/// floor and the promoted values show again.
#[test]
fn test_retain_above_position_keeps_tombstones() {
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = shape.ks(KeySpace::first());
    let promoted = WalPosition::new(WalPosition::encode_offset(1, 100, 1), 10);
    for keep_tombstones in [false, true] {
        // Blobs deserialize flat-only: the promoted values sit in flat,
        // as they do in a cell loaded from its levels.
        let mut on_disk = IndexTable::default();
        on_disk.insert(Bytes::from(vec![1u8]), promoted);
        on_disk.insert(Bytes::from(vec![3u8]), promoted);
        let mut index = LookupHeaderIndex
            .deserialize_index(ks, LookupHeaderIndex.serialize_index(&on_disk, ks));
        index.remove(Bytes::from(vec![1u8]), WalPosition::test_value(200));
        index.insert(Bytes::from(vec![2u8]), WalPosition::test_value(150));
        index.insert(Bytes::from(vec![3u8]), WalPosition::test_value(180));
        assert!(index.retain_above_position(LastProcessed::new(250), keep_tombstones));
        let (shadowed, below_floor) = if keep_tombstones {
            (WalPosition::INVALID, Some(WalPosition::INVALID))
        } else {
            (promoted, None)
        };
        assert_eq!(index.get(&[1]), Some(shadowed), "{keep_tombstones}");
        assert_eq!(index.get(&[2]), below_floor, "{keep_tombstones}");
        assert_eq!(index.get(&[3]), Some(shadowed), "{keep_tombstones}");
        assert!(
            !index.retain_above_position(LastProcessed::new(250), keep_tombstones),
            "a second pass finds nothing to change ({keep_tombstones})"
        );
    }
}

/// An entry at the tombstone sentinel offset (how blobs written by some
/// earlier builds store tombstones) is written back as a tombstone, and
/// shadows the key after a round-trip.
#[test]
fn test_varlen_sentinel_offset_entry_written_as_tombstone() {
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks = shape.ks(KeySpace::first());
    for len in [0, 0x3FFF_FFFF] {
        let mut table = IndexTable::default();
        table.insert(
            Bytes::from(vec![1u8]),
            WalPosition::new(WalPosition::INVALID.offset(), len),
        );
        table.insert(Bytes::from(vec![2u8]), WalPosition::test_value(100));
        table.clean_self();
        let deserialized = LookupHeaderIndex
            .deserialize_index(ks, LookupHeaderIndex.serialize_index(&table, ks));
        assert_eq!(deserialized.get(&[1]), Some(WalPosition::INVALID));
        assert_eq!(deserialized.get(&[2]), Some(WalPosition::test_value(100)));
    }
}

/// Regression test: tombstones in varlen serialized blobs must survive
/// deserialize/serialize round-trips. The two-level LSM relies on L0
/// preserving `Removed` entries so they can shadow keys still present in
/// L1. An earlier implementation decoded flat entries via
/// `into_update_position`, which produced `{u64::MAX, 0}` for a tombstone
/// — not equal to `WalPosition::INVALID`'s `{u64::MAX, u32::MAX}`
/// sentinel — and `from_disk` then re-encoded them as Clean entries
/// pointing at offset `u64::MAX`, silently losing the tombstone.
#[test]
fn test_varlen_tombstone_roundtrip() {
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);
    let index_format = LookupHeaderIndex;

    // Populate across several micro-cells so the streaming deserialize
    // exercises multi-section splice.
    let mut table = IndexTable::default();
    for b in 0u8..=31 {
        table.insert(
            Bytes::from(vec![b]),
            WalPosition::test_value(b as u64 + 100),
        );
    }
    // Remove half of them — these produce Removed-kind entries in the
    // table and serialize as on-disk tombstones.
    for b in (0u8..=31).step_by(2) {
        table.remove(
            Bytes::from(vec![b]),
            WalPosition::test_value(9000 + b as u64),
        );
    }

    let serialized = index_format.serialize_index(&table, ks);
    let deserialized = index_format.deserialize_index(ks, serialized);

    for b in 0u8..=31 {
        let got = deserialized.get(&[b]);
        if b % 2 == 0 {
            assert_eq!(
                got,
                Some(WalPosition::INVALID),
                "key [{b}] should be a tombstone after round-trip",
            );
        } else {
            assert_eq!(
                got,
                Some(WalPosition::test_value(b as u64 + 100)),
                "key [{b}] should survive as a live entry",
            );
        }
    }
}

#[test]
pub fn test_index_lookup() {
    let index = LookupHeaderIndex;
    test_index_lookup_inner(&index);
}

#[test]
pub fn test_index_lookup_random() {
    let index = LookupHeaderIndex;
    test_index_lookup_random_inner(&index);
}

/// Tests for the next_entry_unloaded function
#[test]
fn test_next_entry_unloaded() {
    let index_format = LookupHeaderIndex;
    crate::index::index_format::test::test_next_entry_unloaded_inner(&index_format);
}

#[test]
fn test_next_entry_unloaded_empty_index() {
    let index_format = LookupHeaderIndex;
    crate::index::index_format::test::test_next_entry_unloaded_empty_index_inner(&index_format);
}

#[test]
fn test_next_entry_micro_cell_boundary() {
    let metrics = Metrics::new();
    // Create a key shape with a larger key space to ensure multiple micro cells
    let shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);

    // Create an index with entries that span multiple micro cells
    let mut table = IndexTable::default();

    // Adding keys that should span across micro cells
    // The exact distribution depends on key_micro_cell function behavior
    for i in 0..20u64 {
        // Create keys with increasing values spread across the key space
        let key_value = i * (u64::MAX / 20);
        let key = key_value.to_be_bytes().to_vec();
        table.insert(Bytes::from(key), WalPosition::test_value(i));
    }

    // Convert the table to bytes
    let index_format = LookupHeaderIndex;
    let serialized = index_format.clean_serialize_index(&mut table, ks);

    // Use the MockRandomRead from the test module in index_format.rs
    let reader = MockRandomRead::new(serialized);
    let dummy_pos = WalPosition::test_value(0);

    // Test forward iteration across all entries to verify micro cell boundaries,
    // reusing the cache across calls as a real iterator would.
    let mut current_key: Option<Bytes> = None;
    let mut count = 0;
    let mut cache = None;

    loop {
        let result = index_format.next_entry_unloaded::<WalPosition>(
            ks,
            &reader,
            current_key.as_deref(),
            Direction::Forward,
            &metrics,
            dummy_pos,
            &mut cache,
        );

        if result.is_none() {
            break;
        }

        let (key, _) = result.unwrap();
        current_key = Some(key);
        count += 1;
    }

    // Verify we can iterate through all entries
    assert_eq!(count, 20, "Should iterate through all 20 entries");

    // Test backward iteration with a fresh cache
    let mut current_key: Option<Bytes> = None;
    let mut count = 0;
    let mut cache = None;

    loop {
        let result = index_format.next_entry_unloaded::<WalPosition>(
            ks,
            &reader,
            current_key.as_deref(),
            Direction::Backward,
            &metrics,
            dummy_pos,
            &mut cache,
        );

        if result.is_none() {
            break;
        }

        let (key, _) = result.unwrap();
        current_key = Some(key);
        count += 1;
    }

    // Verify we can iterate through all entries backwards
    assert_eq!(count, 20, "Should iterate through all 20 entries backward");
}

#[test]
fn test_next_entry_cache_reduces_io() {
    let metrics = Metrics::new();
    // Use a small key space so all keys land in few micro-cells.
    let shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);

    let mut table = IndexTable::default();
    // Pack many consecutive keys so they share micro-cells.
    for i in 0u64..50 {
        let key = (i * 100_000_000_000_000u64).to_be_bytes().to_vec();
        table.insert(Bytes::from(key), WalPosition::test_value(i));
    }

    let index_format = LookupHeaderIndex;
    let serialized = index_format.clean_serialize_index(&mut table, ks);
    let reader = MockRandomRead::new(serialized);
    let dummy_pos = WalPosition::test_value(42);

    // Iterate with cache enabled, counting reads.
    let mut current_key: Option<Bytes> = None;
    let mut count = 0;
    let mut cache = None;
    reader.reset_call_count();

    loop {
        let result = index_format.next_entry_unloaded::<WalPosition>(
            ks,
            &reader,
            current_key.as_deref(),
            Direction::Forward,
            &metrics,
            dummy_pos,
            &mut cache,
        );
        if result.is_none() {
            break;
        }
        let (key, _) = result.unwrap();
        current_key = Some(key);
        count += 1;
    }
    assert_eq!(count, 50);
    let cached_reads = reader.call_count();

    // Iterate again without cache (fresh None each call).
    let mut current_key: Option<Bytes> = None;
    reader.reset_call_count();

    loop {
        let result = index_format.next_entry_unloaded::<WalPosition>(
            ks,
            &reader,
            current_key.as_deref(),
            Direction::Forward,
            &metrics,
            dummy_pos,
            &mut None,
        );
        if result.is_none() {
            break;
        }
        let (key, _) = result.unwrap();
        current_key = Some(key);
    }
    let uncached_reads = reader.call_count();

    // With caching we should issue strictly fewer I/O calls.
    assert!(
        cached_reads < uncached_reads,
        "cache={cached_reads} should be less than no-cache={uncached_reads}"
    );
}

/// Mirrors `test_next_entry_micro_cell_boundary` for variable-length key spaces.
/// Uses 256 single-byte keys to guarantee multiple micro-cells are populated,
/// then verifies forward and backward iteration visits every key in order.
#[test]
fn test_varlen_next_entry_unloaded() {
    let metrics = Metrics::new();
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::variable_length(),
        1,
        KeyType::uniform(1),
        Default::default(),
    );
    let ks_id = KeySpace::first();
    let ks = shape.ks(ks_id);

    // Build a sorted key list to compare against iterator output.
    let mut keys: Vec<Vec<u8>> = (0u8..=255).map(|b| vec![b]).collect();
    keys.push(vec![]); // empty key sorts first
    keys.sort();

    let mut table = IndexTable::default();
    for (i, key) in keys.iter().enumerate() {
        table.insert(Bytes::from(key.clone()), WalPosition::test_value(i as u64));
    }

    let index_format = LookupHeaderIndex;
    let serialized = index_format.clean_serialize_index(&mut table, ks);
    let reader = MockRandomRead::new(serialized);
    let dummy_pos = WalPosition::test_value(0);

    // Forward iteration
    let mut current_key: Option<Bytes> = None;
    let mut forward: Vec<Bytes> = Vec::new();
    let mut cache = None;
    loop {
        let result = index_format.next_entry_unloaded::<WalPosition>(
            ks,
            &reader,
            current_key.as_deref(),
            Direction::Forward,
            &metrics,
            dummy_pos,
            &mut cache,
        );
        let Some((key, _)) = result else { break };
        current_key = Some(key.clone());
        forward.push(key);
    }
    assert_eq!(forward.len(), keys.len(), "forward: wrong count");
    for (i, k) in forward.iter().enumerate() {
        assert_eq!(k.as_ref(), keys[i].as_slice(), "forward: wrong key at {i}");
    }

    // Backward iteration
    let mut current_key: Option<Bytes> = None;
    let mut backward: Vec<Bytes> = Vec::new();
    let mut cache = None;
    loop {
        let result = index_format.next_entry_unloaded::<WalPosition>(
            ks,
            &reader,
            current_key.as_deref(),
            Direction::Backward,
            &metrics,
            dummy_pos,
            &mut cache,
        );
        let Some((key, _)) = result else { break };
        current_key = Some(key.clone());
        backward.push(key);
    }
    assert_eq!(backward.len(), keys.len(), "backward: wrong count");
    for (i, k) in backward.iter().enumerate() {
        let expected = &keys[keys.len() - 1 - i];
        assert_eq!(
            k.as_ref(),
            expected.as_slice(),
            "backward: wrong key at position {i}"
        );
    }
}
