use super::*;
use bytes::BytesMut;

#[test]
fn test_position() {
    let mut buf = BytesMut::new();
    WalPosition::TEST.write_to_buf(&mut buf);
    let bytes: bytes::Bytes = buf.into();
    let mut buf = bytes.as_ref();
    let position = WalPosition::read_from_buf(&mut buf);
    assert_eq!(position, WalPosition::TEST);
}

#[test]
fn test_generation_encoding_g0_passthrough() {
    // G0 must be a no-op for any generation_bits.
    for gen_bits in 0..=4u8 {
        let enc = WalPosition::encode_offset(0, 12345, gen_bits);
        assert_eq!(enc, 12345);
        assert_eq!(WalPosition::decode_offset(enc, gen_bits), (0, 12345));
    }
}

#[test]
fn test_generation_encoding_single_non_g0() {
    // Two generations total -> only G1 exists in non-G0 space, no bits needed.
    let gen_bits = 0;
    let enc = WalPosition::encode_offset(1, 999, gen_bits);
    assert_eq!(WalPosition::decode_offset(enc, gen_bits), (1, 999));
    // Top bit must be set.
    assert_ne!(enc >> 63, 0);
}

#[test]
fn test_generation_encoding_multiple_non_g0() {
    // 4 generations: G1..G3 need 2 bits.
    let gen_bits = 2;
    for g in 1u8..=3 {
        for raw in [0u64, 1, 1024, (1u64 << 50) - 1] {
            let enc = WalPosition::encode_offset(g, raw, gen_bits);
            let (decoded_gen, decoded_raw) = WalPosition::decode_offset(enc, gen_bits);
            assert_eq!((decoded_gen, decoded_raw), (g, raw));
        }
    }
}

#[test]
fn test_generation_round_trip_via_wal_position() {
    let gen_bits = 1;
    let p = WalPosition::for_generation(2, 42, 16, gen_bits);
    assert_eq!(p.generation(gen_bits), 2);
    assert_eq!(p.raw_offset(gen_bits), 42);
    assert_eq!(p.frame_len(), 16);
}

#[test]
fn test_offset_newer_than() {
    let flagged = |x: u64| (1u64 << 63) | x;
    // Same class: raw offset order, strict.
    assert!(WalPosition::offset_newer_than(2, 1));
    assert!(!WalPosition::offset_newer_than(1, 2));
    assert!(!WalPosition::offset_newer_than(1, 1));
    assert!(WalPosition::offset_newer_than(flagged(2), flagged(1)));
    // Cross class: a G0 offset postdates any flagged one regardless of
    // magnitude.
    assert!(WalPosition::offset_newer_than(1, flagged(50)));
    assert!(!WalPosition::offset_newer_than(flagged(50), 1));
    // The INVALID sentinel (u64::MAX) is flagged: a live G0 write
    // postdates a disk tombstone.
    assert!(WalPosition::offset_newer_than(1, u64::MAX));
    assert!(!WalPosition::offset_newer_than(u64::MAX, 1));
}
