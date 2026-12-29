use super::*;
use crate::cell::CellIdBytesContainer;
use hex_literal::hex;
use rand::prelude::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::HashMap;
use std::collections::hash_map::Entry;

#[test]
fn test_make_reset_mask() {
    let f = PrefixedUniformKeyConfig::make_reset_mask;
    assert_eq!(f(0), 0b1111_1111);
    assert_eq!(f(1), 0b1111_1110);
    assert_eq!(f(2), 0b1111_1100);
    assert_eq!(f(7), 0b1000_0000);
}

#[test]
fn index_prefix_test() {
    let key_shape = KeyShape::new_single(4, 2, KeyType::prefix_uniform(2, 0));
    let ks = KeySpace::first();
    let ks = key_shape.ks(ks);

    assert_eq!(c(&hex!("1234")), ks.cell_id(&hex!("12345678")));
    assert_eq!(&hex!("5678"), ks.index_prefix(&hex!("12345678")));
    let prefix = 0x56780000;
    assert_eq!(prefix, ks.index_prefix_u32(&hex!("12345678")));

    let cell_prefix_range = ks.index_prefix_range(&ks.cell_id(&hex!("12345678")));
    assert_eq!(cell_prefix_range.start, 0);
    assert_eq!(cell_prefix_range.end, 0x1_0000_0000);
}

#[test]
fn test_prefix_range_for_prefix_key() {
    let config = PrefixedUniformKeyConfig::new(1, 0);
    assert_prefix_range_eq(0x0000_0000..0x1_0000_0000, config.prefix_range(111));
    let config = PrefixedUniformKeyConfig::new(1, 7);
    assert_prefix_range_eq(0x0000_0000..0x8000_0000, config.prefix_range(0));
    assert_prefix_range_eq(0x0000_0000..0x8000_0000, config.prefix_range(15));
    assert_prefix_range_eq(0x0000_0000..0x8000_0000, config.prefix_range(0x7f));
    assert_prefix_range_eq(0x8000_0000..0x1_0000_0000, config.prefix_range(0x80));
    assert_prefix_range_eq(0x8000_0000..0x1_0000_0000, config.prefix_range(0xff));
}

#[test]
fn test_prefix_falls_in_range() {
    // todo do we want to support num mutexes that are not power of 2?
    for mutexes in [1, 16, 256 /*, 12*/] {
        test_prefix_falls_in_range_impl(mutexes, KeyType::uniform(1));
        test_prefix_falls_in_range_impl(mutexes, KeyType::uniform(64));
        test_prefix_falls_in_range_impl(mutexes, KeyType::uniform(256));
        test_prefix_falls_in_range_impl(mutexes, KeyType::prefix_uniform(8, 4));
        test_prefix_falls_in_range_impl(mutexes, KeyType::prefix_uniform(15, 4));
    }
}

fn test_prefix_falls_in_range_impl(mutexes: usize, key_type: KeyType) {
    let key_shape = KeyShape::new_single(32, mutexes, key_type);
    let ks = KeySpace::first();
    let ks = key_shape.ks(ks);
    let mut rng = StdRng::from_seed(Default::default());
    for _ in 0..1024 {
        let mut key = vec![0u8; 32];
        rng.fill(&mut key[..]);
        test_prefix_falls_in_range_for_key(mutexes, &key_type, ks, &key);
    }
    // border values
    test_prefix_falls_in_range_for_key(mutexes, &key_type, ks, &[0x0u8; 32]);
    test_prefix_falls_in_range_for_key(mutexes, &key_type, ks, &[0xffu8; 32]);
}

#[track_caller]
fn test_prefix_falls_in_range_for_key(
    mutexes: usize,
    key_type: &KeyType,
    ks: &KeySpaceDesc,
    key: &[u8],
) {
    let prefix = ks.index_prefix_u32(key) as u64;
    let cell = ks.cell_id(key);
    let range = ks.index_prefix_range(&cell);
    if !range.contains(&prefix) {
        let mut formatted_key = String::default();
        for chunk in key.chunks(8) {
            formatted_key.push_str(&hex::encode(chunk));
            formatted_key.push('_');
        }
        panic!(
            "Failed for key {formatted_key}, cell {cell:x?}, prefix {prefix:x}, range {range:x?}, key type {key_type:?}, mutexes {mutexes}"
        );
    }
}

#[track_caller]
fn assert_prefix_range_eq(r1: Range<u64>, r2: Range<u64>) {
    if r1 != r2 {
        panic!(
            "{:08x}..{:08x} != {:08x}..{:08x}",
            r1.start, r1.end, r2.start, r2.end
        )
    }
}

#[test]
fn test_prefix_range_u8() {
    for bits in 0..8 {
        let c = PrefixedUniformKeyConfig::new(1, bits);
        test_prefix_range_config(bits, &c);
    }
}

fn test_prefix_range_config(bits: usize, c: &PrefixedUniformKeyConfig) {
    // Assert invariants (I) and (II) for prefix_range_u8 (see docs)
    let mut ranges = HashMap::<u8, (usize, RangeInclusive<u8>)>::default();
    for v in 0..=u8::MAX {
        let range = c.prefix_range_u8(v);
        assert!(
            range.contains(&v),
            "prefix_range_u8 {range:?} for value {v} does not contain that value"
        );
        let cluster_id = c.cluster_bits(v);
        match ranges.entry(cluster_id) {
            Entry::Vacant(va) => {
                va.insert((1, range));
            }
            Entry::Occupied(oc) => {
                let (count, oc_range) = oc.into_mut();
                assert_eq!(oc_range, &range);
                *count += 1;
            }
        }
    }
    // Assert that configuration with n cluster bits splits space into 2^(8-n) chunks
    assert_eq!(2usize.pow((8 - bits) as u32), ranges.len(), "bits={bits}");
    // Assert that space split into equal 'chunks' of 2^n size
    let expected_count = 2usize.pow(bits as u32);
    for (_, (count, _)) in ranges {
        assert_eq!(expected_count, count, "bits={bits}");
    }
}

fn c(s: &[u8]) -> CellId {
    CellId::Bytes(CellIdBytesContainer::from(s))
}

#[test]
fn test_from_prefix_bits_8_bits() {
    // Test 8-bit prefix: first byte determines the cell
    let key_type = KeyType::from_prefix_bits(8);
    let key_shape = KeyShape::new_single(32, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Keys with same first byte map to same cell
    assert_eq!(ksd.cell_id(&[0xAA, 0x00, 0x00, 0x00]), c(&[0xAA]));
    assert_eq!(ksd.cell_id(&[0xAA, 0xFF, 0x11, 0x22]), c(&[0xAA]));

    // Keys with different first byte map to different cells
    assert_eq!(ksd.cell_id(&[0xBB, 0x00, 0x00, 0x00]), c(&[0xBB]));
}

#[test]
fn test_from_prefix_bits_12_bits() {
    // Test 12-bit prefix: first byte + top 4 bits of second byte
    let key_type = KeyType::from_prefix_bits(12);
    let key_shape = KeyShape::new_single(32, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Keys with same top 12 bits map to same cell
    assert_eq!(
        ksd.cell_id(&[0xAB, 0b11000000, 0x00, 0x00]),
        c(&[0xAB, 0b11000000])
    );
    assert_eq!(
        ksd.cell_id(&[0xAB, 0b11000101, 0xFF, 0x11]),
        c(&[0xAB, 0b11000000])
    );

    // Keys with different top 12 bits map to different cells
    assert_eq!(
        ksd.cell_id(&[0xAB, 0b11010000, 0x00, 0x00]),
        c(&[0xAB, 0b11010000])
    );
}

#[test]
fn test_from_prefix_bits_1_bit() {
    // Test 1-bit prefix: only the MSB of first byte matters
    let key_type = KeyType::from_prefix_bits(1);
    let key_shape = KeyShape::new_single(32, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Keys with MSB=0 map to same cell
    assert_eq!(
        ksd.cell_id(&[0b00000000, 0xFF, 0xFF, 0xFF]),
        c(&[0b00000000])
    );
    assert_eq!(
        ksd.cell_id(&[0b01111111, 0x00, 0x00, 0x00]),
        c(&[0b00000000])
    );

    // Keys with MSB=1 map to same cell (different from MSB=0)
    assert_eq!(
        ksd.cell_id(&[0b10000000, 0x00, 0x00, 0x00]),
        c(&[0b10000000])
    );
    assert_eq!(
        ksd.cell_id(&[0b11111111, 0xFF, 0xFF, 0xFF]),
        c(&[0b10000000])
    );
}

#[test]
fn test_from_prefix_bits_9_bits() {
    // Test 9-bit prefix: first byte + top 1 bit of second byte
    let key_type = KeyType::from_prefix_bits(9);
    let key_shape = KeyShape::new_single(32, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Keys with same top 9 bits map to same cell
    assert_eq!(
        ksd.cell_id(&[0xAA, 0b10000000, 0x00, 0x00]),
        c(&[0xAA, 0b10000000])
    );
    assert_eq!(
        ksd.cell_id(&[0xAA, 0b11111111, 0x11, 0x22]),
        c(&[0xAA, 0b10000000])
    );

    // Keys with different top 9 bits map to different cells
    assert_eq!(
        ksd.cell_id(&[0xAA, 0b01111111, 0x00, 0x00]),
        c(&[0xAA, 0b00000000])
    );
}

#[test]
fn test_from_prefix_bits_15_bits() {
    // Test 15-bit prefix: first byte + top 7 bits of second byte
    let key_type = KeyType::from_prefix_bits(15);
    let key_shape = KeyShape::new_single(32, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Keys with same top 15 bits map to same cell
    assert_eq!(
        ksd.cell_id(&[0xAB, 0b11111110, 0x00, 0x00]),
        c(&[0xAB, 0b11111110])
    );
    assert_eq!(
        ksd.cell_id(&[0xAB, 0b11111111, 0x11, 0x22]),
        c(&[0xAB, 0b11111110])
    );

    // Keys with different top 15 bits map to different cells
    assert_eq!(
        ksd.cell_id(&[0xAB, 0b11111100, 0x00, 0x00]),
        c(&[0xAB, 0b11111100])
    );
}

#[test]
fn test_from_prefix_bits_16_bits() {
    // Test 16-bit prefix: first two bytes determine the cell
    let key_type = KeyType::from_prefix_bits(16);
    let key_shape = KeyShape::new_single(32, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Keys with same first two bytes map to same cell
    assert_eq!(ksd.cell_id(&[0x12, 0x34, 0x00, 0x00]), c(&[0x12, 0x34]));
    assert_eq!(ksd.cell_id(&[0x12, 0x34, 0xFF, 0xFF]), c(&[0x12, 0x34]));

    // Keys with different first two bytes map to different cells
    assert_eq!(ksd.cell_id(&[0x12, 0x35, 0x00, 0x00]), c(&[0x12, 0x35]));
}

#[test]
#[should_panic(expected = "prefix_bits must be greater than 0")]
fn test_from_prefix_bits_zero() {
    KeyType::from_prefix_bits(0);
}

#[test]
#[should_panic(expected = "exceeds maximum key length")]
fn test_from_prefix_bits_too_large() {
    let max_bits = (MAX_KEY_LEN as u64) * 8;
    KeyType::from_prefix_bits(max_bits + 1);
}

#[test]
fn test_cell_range_uniform() {
    // Create a key shape with 4 cells (2 mutexes, 2 cells per mutex)
    let key_shape = KeyShape::new_single(10, 2, KeyType::uniform(2));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Test cell 0: range 0x00000000..0x40000000
    let (first, last) = ksd.cell_range(&CellId::Integer(0));
    assert_eq!(first.as_slice(), &hex!("00000000 00000000 0000"));
    assert_eq!(last.as_slice(), &hex!("3fffffff ffffffff ffff"));

    // Test cell 1: range 0x40000000..0x80000000
    let (first, last) = ksd.cell_range(&CellId::Integer(1));
    assert_eq!(first.as_slice(), &hex!("40000000 00000000 0000"));
    assert_eq!(last.as_slice(), &hex!("7fffffff ffffffff ffff"));

    // Test cell 3 (last cell): range 0xC0000000..0x100000000
    let (first, last) = ksd.cell_range(&CellId::Integer(3));
    assert_eq!(first.as_slice(), &hex!("c0000000 00000000 0000"));
    assert_eq!(last.as_slice(), &hex!("ffffffff ffffffff ffff"));
}

#[test]
fn test_cell_range_prefixed_uniform() {
    // Create a key shape with 2-byte prefix
    let key_shape = KeyShape::new_single(10, 16, KeyType::from_prefix_bits(16));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Test cell [0x12, 0x34]
    let cell = c(&[0x12, 0x34]);
    let (first, last) = ksd.cell_range(&cell);
    assert_eq!(first.as_slice(), &hex!("1234 00000000 00000000"));
    assert_eq!(last.as_slice(), &hex!("1234 ffffffff ffffffff"));

    // Test cell [0xff, 0xff] (last cell)
    let cell = c(&[0xff, 0xff]);
    let (first, last) = ksd.cell_range(&cell);
    assert_eq!(first.as_slice(), &hex!("ffff 00000000 00000000"));
    assert_eq!(last.as_slice(), &hex!("ffff ffffffff ffffffff"));
}

#[test]
fn test_map_key_range_to_cell_range_uniform() {
    // Create a key shape with 4 cells (2 mutexes, 2 cells per mutex)
    let key_shape = KeyShape::new_single(32, 2, KeyType::uniform(2));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Each cell covers (u32::MAX + 1) / 4 = 0x40000000 u32 values
    // Cell 0: 0x00000000..0x40000000
    // Cell 1: 0x40000000..0x80000000
    // Cell 2: 0x80000000..0xC0000000
    // Cell 3: 0xC0000000..0x100000000

    // Test valid range from cell 0 to cell 1
    let mut from_key = vec![0u8; 32];
    from_key[0..4].copy_from_slice(&0x00000000u32.to_be_bytes());

    let mut to_key = vec![0xFFu8; 32];
    to_key[0..4].copy_from_slice(&0x7FFFFFFFu32.to_be_bytes());

    let (from_cell, to_cell) = ksd.map_key_range_to_cell_range(&from_key, &to_key);
    assert_eq!(from_cell, CellId::Integer(0));
    assert_eq!(to_cell, CellId::Integer(1));

    // Test single cell range
    let mut from_key2 = vec![0u8; 32];
    from_key2[0..4].copy_from_slice(&0x40000000u32.to_be_bytes());

    let mut to_key2 = vec![0xFFu8; 32];
    to_key2[0..4].copy_from_slice(&0x7FFFFFFFu32.to_be_bytes());

    let (from_cell2, to_cell2) = ksd.map_key_range_to_cell_range(&from_key2, &to_key2);
    assert_eq!(from_cell2, CellId::Integer(1));
    assert_eq!(to_cell2, CellId::Integer(1));
}

#[test]
#[should_panic(expected = "from_inclusive is not the first key in its cell")]
fn test_map_key_range_invalid_from_key_uniform() {
    let key_shape = KeyShape::new_single(32, 2, KeyType::uniform(2));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // First key with non-zero byte at position 5
    let mut from_key = vec![0u8; 32];
    from_key[5] = 1;

    let to_key = vec![0xFFu8; 32];
    ksd.map_key_range_to_cell_range(&from_key, &to_key);
}

#[test]
#[should_panic(expected = "to_inclusive is not the last key in its cell")]
fn test_map_key_range_invalid_to_key_uniform() {
    let key_shape = KeyShape::new_single(32, 2, KeyType::uniform(2));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    let from_key = vec![0u8; 32];

    // Last key with non-FF byte at position 5
    let mut to_key = vec![0xFFu8; 32];
    to_key[5] = 0xFE;

    ksd.map_key_range_to_cell_range(&from_key, &to_key);
}

#[test]
fn test_map_key_range_to_cell_range_prefixed_uniform() {
    // Create a key shape with 2-byte prefix
    let key_shape = KeyShape::new_single(32, 16, KeyType::prefix_uniform(2, 0));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Test range from one cell to another
    let mut from_key = vec![0u8; 32];
    from_key[0] = 0x12;
    from_key[1] = 0x34;
    // Rest are zeros

    let mut to_key = vec![0xFFu8; 32];
    to_key[0] = 0x56;
    to_key[1] = 0x78;
    // Rest are 0xFF

    let (from_cell, to_cell) = ksd.map_key_range_to_cell_range(&from_key, &to_key);
    assert_eq!(from_cell, c(&[0x12, 0x34]));
    assert_eq!(to_cell, c(&[0x56, 0x78]));
}

#[test]
#[should_panic(expected = "from_inclusive is not the first key in its cell")]
fn test_map_key_range_invalid_from_key_prefixed() {
    let key_shape = KeyShape::new_single(32, 16, KeyType::prefix_uniform(2, 0));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // First key with non-zero byte after prefix
    let mut from_key = vec![0u8; 32];
    from_key[0] = 0x12;
    from_key[1] = 0x34;
    from_key[2] = 1; // Should be 0

    let to_key = vec![0xFFu8; 32];
    ksd.map_key_range_to_cell_range(&from_key, &to_key);
}

#[test]
#[should_panic(expected = "to_inclusive is not the last key in its cell")]
fn test_map_key_range_invalid_to_key_prefixed() {
    let key_shape = KeyShape::new_single(32, 16, KeyType::prefix_uniform(2, 0));
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    let from_key = vec![0u8; 32];

    // Last key with non-FF byte after prefix
    let mut to_key = vec![0xFFu8; 32];
    to_key[0] = 0x56;
    to_key[1] = 0x78;
    to_key[2] = 0xFE; // Should be 0xFF

    ksd.map_key_range_to_cell_range(&from_key, &to_key);
}

#[test]
fn test_cell_range_non_byte_aligned_prefix() {
    // Test with 4-bit prefix (non-byte aligned)
    // Key length = 2 bytes, prefix = 4 bits
    // This means prefix_len_bytes = 1, cluster_bits = 4
    let key_type = KeyType::from_prefix_bits(4);
    let key_shape = KeyShape::new_single(2, 16, key_type);
    let ks = KeySpace::first();
    let ksd = key_shape.ks(ks);

    // Test edge case: prefix 0b0000_0000 should cover 0b0000_xxxx
    let cell0 = c(&[0b0000_0000]);
    let (first_key0, last_key0) = ksd.cell_range(&cell0);

    assert_eq!(first_key0.as_slice(), &[0b0000_0000, 0b0000_0000]);
    assert_eq!(last_key0.as_slice(), &[0b0000_1111, 0b1111_1111]);

    // Test cell with prefix 0b0011_0000
    // With 4-bit prefix and 4 cluster bits, this cell should cover 0b0011_xxxx
    let cell = c(&[0b0011_0000]);
    let (first_key, last_key) = ksd.cell_range(&cell);

    assert_eq!(first_key.as_slice(), &[0b0011_0000, 0b0000_0000]);
    // Last key should be 0b0011_1111 (not 0b0011_0000!)
    // because the 4-bit prefix 0b0011 covers 0b0011_0000 through 0b0011_1111
    assert_eq!(last_key.as_slice(), &[0b0011_1111, 0b1111_1111]);

    // Test another cell with prefix 0b1010_0000
    // Should cover 0b1010_xxxx
    let cell2 = c(&[0b1010_0000]);
    let (first_key2, last_key2) = ksd.cell_range(&cell2);

    assert_eq!(first_key2.as_slice(), &[0b1010_0000, 0b0000_0000]);
    assert_eq!(last_key2.as_slice(), &[0b1010_1111, 0b1111_1111]);

    // Test edge case: prefix 0b1111_0000 should cover 0b1111_xxxx
    let cell3 = c(&[0b1111_0000]);
    let (first_key3, last_key3) = ksd.cell_range(&cell3);

    assert_eq!(first_key3.as_slice(), &[0b1111_0000, 0b0000_0000]);
    assert_eq!(last_key3.as_slice(), &[0b1111_1111, 0b1111_1111]);
}
