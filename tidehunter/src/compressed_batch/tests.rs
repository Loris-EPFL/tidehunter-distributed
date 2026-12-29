use super::*;

fn record(ks: u8, k: &[u8], v: &[u8]) -> WalEntry {
    WalEntry::Record(
        KeySpace(ks),
        Bytes::from(k.to_vec()),
        Bytes::from(v.to_vec()),
        false,
    )
}

fn remove(ks: u8, k: &[u8]) -> WalEntry {
    WalEntry::Remove(KeySpace(ks), Bytes::from(k.to_vec()))
}

#[test]
fn round_trip_lz4() {
    let entries = vec![
        record(1, b"key-1", &[42u8; 256]),
        remove(2, b"key-2"),
        record(1, b"key-3", b"hello world"),
    ];
    let encoded = CompressedBatch::encode(&entries, BatchCodec::Lz4);
    assert_eq!(encoded.codec, BatchCodec::Lz4);
    let decoded = encoded.decompress();
    assert_eq!(decoded.len() as u32, encoded.uncompressed_len);

    let got: Vec<_> = InnerIter::new(decoded.clone()).collect();
    assert_eq!(got.len(), 3);

    let v = find_record(&decoded, KeySpace(1), b"key-1").expect("present");
    assert_eq!(&v[..], &[42u8; 256]);

    assert!(find_record(&decoded, KeySpace(2), b"key-2").is_none()); // tombstone
    assert!(find_record(&decoded, KeySpace(1), b"missing").is_none());
}

#[test]
fn iter_preserves_insertion_order() {
    let entries = vec![
        record(0, b"a", b"v-a"),
        remove(0, b"b"),
        record(0, b"c", b"v-c"),
        remove(0, b"d"),
    ];
    let decoded = CompressedBatch::encode(&entries, BatchCodec::Lz4).decompress();
    let kinds: Vec<_> = InnerIter::new(decoded)
        .map(|e| match e {
            WalEntry::Record(_, k, _, _) => ("r", k.to_vec()),
            WalEntry::Remove(_, k) => ("t", k.to_vec()),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            ("r", b"a".to_vec()),
            ("t", b"b".to_vec()),
            ("r", b"c".to_vec()),
            ("t", b"d".to_vec()),
        ]
    );
}

#[test]
fn find_record_disambiguates_keyspace() {
    // Same key bytes appear in two different keyspaces with distinct values.
    let entries = vec![
        record(1, b"shared", b"value-in-ks-1"),
        record(2, b"shared", b"value-in-ks-2"),
    ];
    let decoded = CompressedBatch::encode(&entries, BatchCodec::Lz4).decompress();
    assert_eq!(
        &find_record(&decoded, KeySpace(1), b"shared").unwrap()[..],
        b"value-in-ks-1"
    );
    assert_eq!(
        &find_record(&decoded, KeySpace(2), b"shared").unwrap()[..],
        b"value-in-ks-2"
    );
    assert!(find_record(&decoded, KeySpace(3), b"shared").is_none());
}

#[test]
fn find_record_by_uses_predicate_and_keyspace() {
    let entries = vec![
        record(1, b"alpha", b"1a"),
        record(1, b"beta", b"1b"),
        record(2, b"alpha", b"2a"),
        remove(1, b"alpha"), // tombstone in ks=1 must be ignored by find_record_by
    ];
    let decoded = CompressedBatch::encode(&entries, BatchCodec::Lz4).decompress();

    // Match the first record whose key starts with 'b' in ks=1.
    let (k, v) = find_record_by(&decoded, KeySpace(1), |k| k.starts_with(b"b")).unwrap();
    assert_eq!(&k[..], b"beta");
    assert_eq!(&v[..], b"1b");

    // Wrong keyspace — no match.
    assert!(find_record_by(&decoded, KeySpace(2), |k| k.starts_with(b"b")).is_none());

    // Predicate that never matches.
    assert!(find_record_by(&decoded, KeySpace(1), |_| false).is_none());
}

#[test]
fn empty_batch_round_trips() {
    let encoded = CompressedBatch::encode(&[], BatchCodec::Lz4);
    let decoded = encoded.decompress();
    // count(4 bytes) + zero entries
    assert_eq!(encoded.uncompressed_len, 4);
    assert_eq!(InnerIter::new(decoded.clone()).count(), 0);
    assert!(find_record(&decoded, KeySpace(0), b"anything").is_none());
}

#[test]
fn large_value_round_trips() {
    // Exercise the u32 value_len path with a value bigger than u16::MAX.
    let big = vec![0x5au8; 200_000];
    let entries = vec![record(7, b"big", &big)];
    let decoded = CompressedBatch::encode(&entries, BatchCodec::Lz4).decompress();
    let v = find_record(&decoded, KeySpace(7), b"big").unwrap();
    assert_eq!(v.len(), big.len());
    assert_eq!(&v[..], &big[..]);
}

#[test]
fn empty_key_and_value_round_trip() {
    let entries = vec![record(0, b"", b""), remove(0, b"")];
    let decoded = CompressedBatch::encode(&entries, BatchCodec::Lz4).decompress();
    let entries_back: Vec<_> = InnerIter::new(decoded.clone()).collect();
    assert_eq!(entries_back.len(), 2);
    let v = find_record(&decoded, KeySpace(0), b"").unwrap();
    assert!(v.is_empty());
}

#[test]
#[should_panic(expected = "Unknown compressed-batch codec byte")]
fn from_u8_panics_on_unknown_codec() {
    let _ = BatchCodec::from_u8(99);
}

#[test]
fn from_u8_accepts_known_codec() {
    assert_eq!(BatchCodec::from_u8(1), BatchCodec::Lz4);
}
