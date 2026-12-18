//! Position ordering, V5 flat codec, caps and sentinel contract.

use super::{CacheAddress, TaggedVersionPosition, VersionPosition};
use crate::distributed::hybrid::location::{LocationTable, StreamLocation};
use crate::distributed::types::{
    BatchVersion, MemberChecksum, OwnerPosition, PhysicalValueAddress, RecordDescriptor, RecordKind,
};
use crate::wal::position::{IndexCut, IndexEntryKind, IndexPosition};
use bytes::BytesMut;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

fn batch(epoch: u64, sequence: u64) -> BatchVersion {
    BatchVersion { epoch, sequence }
}

fn descriptor(offset: u32, len: u32) -> RecordDescriptor {
    RecordDescriptor {
        operation_index: 0,
        offset,
        len,
        keyspace: 0,
        kind: RecordKind::Put,
        key_len: 8,
        value_offset: 0,
        value_len: len.saturating_sub(8),
        checksum: MemberChecksum(0),
    }
}

fn address(partition: u32, generation: u64, offset: u64, len: u32) -> PhysicalValueAddress {
    PhysicalValueAddress {
        partition,
        segment_generation: generation,
        offset,
        len,
    }
}

fn position(epoch: u64, sequence: u64, operation: u32) -> VersionPosition {
    VersionPosition::member(
        batch(epoch, sequence),
        3,
        address(1, 2, 100, 64),
        operation,
        descriptor(12, 30),
        0xdead_beef,
    )
    .expect("valid test position")
}

fn hash_of(value: impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

#[test]
fn member_points_at_the_member_frame() {
    let got = position(1, 4, 7);
    // batch address 100 + native CRC header 8 + in-batch member offset 12.
    assert_eq!(got.offset(), 120);
    assert_eq!(got.len(), 30);
    assert_eq!(got.location_id(), 3);
    assert_eq!(got.payload_crc(), 0xdead_beef);
    assert_eq!(got.operation_index(), 7);
    assert_eq!(got.batch(), batch(1, 4));
}

#[test]
fn owner_dto_member_address_matches_the_published_position() {
    let batch_address = address(1, 2, 100, 64);
    let descriptor = descriptor(12, 30);
    let owner =
        OwnerPosition::member_address(batch_address, descriptor).expect("member address fits");
    let published =
        VersionPosition::member(batch(1, 4), 3, batch_address, 7, descriptor, 0xdead_beef)
            .expect("valid position");
    assert_eq!(owner.offset, published.offset());
    assert_eq!(owner.len, published.len());
    assert_eq!(owner.partition, 1);
    assert_eq!(owner.segment_generation, 2);
}

#[test]
fn address_and_crc_are_payload_not_identity() {
    let first = position(3, 9, 5);
    let moved = first.moved_to(2, 500, 30).expect("valid moved position");
    let recrc = VersionPosition::from_parts(
        first.batch(),
        first.location_id(),
        first.offset(),
        first.len(),
        first.operation_index(),
        1,
    )
    .expect("valid recrc position");

    assert_eq!(first, moved);
    assert_eq!(first, recrc);
    assert_eq!(first.cmp(&moved), std::cmp::Ordering::Equal);
    assert_eq!(first.cmp(&recrc), std::cmp::Ordering::Equal);
    assert_eq!(hash_of(first), hash_of(moved));
    assert_eq!(hash_of(first), hash_of(recrc));
    assert!(!first.same_physical(&moved));
    assert!(!first.same_physical(&recrc));
    // Re-pointing keeps the logical identity: a later write still wins.
    assert!(position(3, 10, 0) > moved);
}

#[test]
fn order_is_batch_then_operation() {
    let earlier_batch = position(2, 1, 9_999);
    let later_batch = position(2, 2, 0);
    assert!(earlier_batch < later_batch, "batch dominates operation");

    let first_op = position(2, 2, 3);
    let second_op = position(2, 2, 4);
    assert!(first_op < second_op, "same batch orders by operation index");

    let next_epoch = position(3, 0, 0);
    assert!(later_batch < next_epoch, "epoch dominates sequence");
}

#[test]
fn below_none_is_false_and_invalid_is_never_below_a_real_cut() {
    let real = position(4, 1, 0);
    let none = <BatchVersion as IndexCut>::NONE;

    assert!(!real.below(none));
    assert!(!VersionPosition::INVALID.below(batch(4, 1)));
    assert!(!VersionPosition::INVALID.is_valid());
    assert!(real.is_valid());

    assert!(position(4, 0, 0).below(batch(4, 1)));
    assert!(!position(4, 1, 0).below(batch(4, 1)), "cut is exclusive");
    assert_eq!(real.frontier(), batch(4, 1));
}

#[test]
fn flat_round_trip_is_28_bytes_for_every_kind() {
    assert_eq!(std::mem::size_of::<VersionPosition>(), 32);
    assert_eq!(std::mem::size_of::<TaggedVersionPosition>(), 40);
    assert_eq!(<VersionPosition as IndexPosition>::LENGTH, 28);

    let original = VersionPosition::from_parts(
        batch(9, (1u64 << 40) - 1),
        (1u32 << 19) - 1,
        (1u64 << 45) - 1,
        (1u32 << 30) - 1,
        (1u32 << 20) - 1,
        0x1234_5678,
    )
    .expect("maximal fields fit");
    for kind in 0..4u8 {
        let mut buf = BytesMut::with_capacity(28);
        original.write_flat(kind, &mut buf);
        assert_eq!(buf.len(), 28, "flat row width");
        let mut row = &buf[..];
        let (decoded, decoded_kind) = VersionPosition::read_flat(&mut row);
        assert!(row.is_empty(), "flat row consumed exactly");
        assert_eq!(decoded_kind, kind);
        assert_eq!(decoded.location_id(), original.location_id());
        assert_eq!(decoded.offset(), original.offset());
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded.epoch(), original.epoch());
        assert_eq!(decoded.sequence(), original.sequence());
        assert_eq!(decoded.operation_index(), original.operation_index());
        assert_eq!(decoded.payload_crc(), original.payload_crc());
        assert_eq!(decoded, original);
    }
}

#[test]
fn flat_tombstone_preserves_kind_and_is_not_a_live_key() {
    use crate::index::index_table::IndexTable;
    use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeyType};
    use minibytes::Bytes;

    let mut buf = BytesMut::with_capacity(28);
    VersionPosition::INVALID.write_flat(IndexEntryKind::Removed.to_u8(), &mut buf);
    let mut row = &buf[..];
    let (decoded, kind) = VersionPosition::read_flat(&mut row);
    assert!(row.is_empty(), "flat row consumed exactly");
    assert!(!decoded.is_valid(), "the sentinel stays invalid");
    assert_eq!(
        kind,
        IndexEntryKind::Removed.to_u8(),
        "the kind bits survive the flat sentinel encoding"
    );
    assert_eq!(decoded.len(), 0, "the flat sentinel normalises len to 0");

    // A tombstone round-tripped through a fixed-size index blob takes the
    // decode-and-rebuild path and lands in the flat buffer. `keys()` must omit
    // it and `get()` must return the sentinel.
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::fixed(4),
        1,
        KeyType::uniform(4),
        Default::default(),
    );
    let ks = shape.ks(KeySpace::first());
    let mut table = IndexTable::<VersionPosition>::default();
    let put = Bytes::copy_from_slice(&[1; 4]);
    let removed = Bytes::copy_from_slice(&[2; 4]);
    table.insert(put.clone(), position(3, 100, 0));
    table.remove(removed.clone(), position(4, 200, 0));
    let mut blob = BytesMut::new();
    table.serialize_index_entries(ks, &mut blob);
    let loaded = IndexTable::deserialize_index_entries(ks, Bytes::from(blob.freeze()));
    assert_eq!(
        loaded.keys().collect::<Vec<_>>(),
        vec![put],
        "a flat tombstone is not a live key"
    );
    assert_eq!(
        loaded.get(&removed),
        Some(VersionPosition::INVALID),
        "the tombstone surfaces as the sentinel"
    );
}

#[test]
fn blob_round_trip_is_28_bytes_and_tombstone_sentinel_is_verbatim() {
    let original = position(9, 123, 456);
    let mut buf = BytesMut::with_capacity(28);
    original.write_blob(&mut buf);
    assert_eq!(buf.len(), 28);
    let mut row = &buf[..];
    let decoded = VersionPosition::read_blob(&mut row);
    assert!(row.is_empty());
    assert_eq!(decoded, original);
    assert_eq!(decoded.offset(), original.offset());
    assert_eq!(decoded.len(), original.len());

    let mut buf = BytesMut::with_capacity(28);
    VersionPosition::INVALID.write_blob(&mut buf);
    assert_eq!(buf.len(), 28);
    assert_eq!(
        u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]),
        u32::MAX,
        "the tombstone sentinel is written verbatim"
    );
    let mut row = &buf[..];
    let decoded = VersionPosition::read_blob(&mut row);
    assert!(!decoded.is_valid());
    assert_eq!(decoded.len(), u32::MAX);
}

#[test]
fn every_field_cap_is_refused_fail_closed() {
    let base = batch(1, 1);
    let cases: Vec<(&str, Result<VersionPosition, _>)> = vec![
        (
            "epoch",
            VersionPosition::from_parts(batch(u64::from(u32::MAX) + 1, 0), 0, 0, 1, 0, 0),
        ),
        (
            "sequence",
            VersionPosition::from_parts(batch(1, 1u64 << 40), 0, 0, 1, 0, 0),
        ),
        (
            "operation",
            VersionPosition::from_parts(base, 0, 0, 1, 1u32 << 20, 0),
        ),
        (
            "length",
            VersionPosition::from_parts(base, 0, 0, 1u32 << 30, 0, 0),
        ),
        (
            "location",
            VersionPosition::from_parts(base, 1u32 << 19, 0, 1, 0, 0),
        ),
        (
            "offset",
            VersionPosition::from_parts(base, 0, 1u64 << 45, 1, 0, 0),
        ),
    ];
    for (field, result) in cases {
        let error = result.expect_err("cap overflow must fail closed");
        assert!(error.to_string().contains("cap"), "{field}: {error}");
    }
    // The exact maxima are accepted.
    assert!(
        VersionPosition::from_parts(
            batch(u64::from(u32::MAX), (1u64 << 40) - 1),
            (1u32 << 19) - 1,
            (1u64 << 45) - 1,
            (1u32 << 30) - 1,
            (1u32 << 20) - 1,
            0,
        )
        .is_ok()
    );
}

#[test]
#[should_panic(expected = "nonzero spare bits")]
fn decode_rejects_nonzero_spare_operation_bits() {
    let mut buf = BytesMut::with_capacity(28);
    let valid = position(1, 1, 0);
    valid.write_flat(0, &mut buf);
    // The operation index is the 3-byte little-endian field at bytes 21..24;
    // its high four bits are spare. Set one of them.
    buf[23] |= 0x10;
    let mut row = &buf[..];
    let _ = VersionPosition::read_flat(&mut row);
}

#[test]
fn tagged_same_physical_sees_a_repoint_that_tagged_equality_hides() {
    let first = position(3, 9, 5);
    let moved = first.moved_to(2, 500, 30).expect("valid moved position");
    let a = first.tag(IndexEntryKind::Clean);
    let b = moved.tag(IndexEntryKind::Clean);
    // Negative control: the default (`==`) is blind to the re-point, which is
    // exactly why the flat branch of `apply_update` needs the override.
    assert_eq!(a, b, "tagged equality is logical");
    assert!(
        !<VersionPosition as IndexPosition>::tagged_same_physical(a, b),
        "a re-point that changes only the address is a physical change"
    );
    assert!(<VersionPosition as IndexPosition>::tagged_same_physical(
        a, a
    ));
}

#[test]
fn tagged_same_physical_distinguishes_crc_kind_and_address() {
    let first = position(3, 9, 5);
    let a = first.tag(IndexEntryKind::Clean);
    let recrc = VersionPosition::from_parts(
        first.batch(),
        first.location_id(),
        first.offset(),
        first.len(),
        first.operation_index(),
        7,
    )
    .expect("valid recrc position")
    .tag(IndexEntryKind::Clean);
    assert!(!<VersionPosition as IndexPosition>::tagged_same_physical(
        a, recrc
    ));
    assert!(!<VersionPosition as IndexPosition>::tagged_same_physical(
        a,
        first.tag(IndexEntryKind::Modified)
    ));
    // Physical identity is address plus CRC, not the logical version: a
    // different address is a different copy even at the same version.
    let moved = first.moved_to(4, 121, 30).expect("valid moved position");
    assert!(!<VersionPosition as IndexPosition>::tagged_same_physical(
        a,
        moved.tag(IndexEntryKind::Clean)
    ));
}

#[test]
fn a_different_address_with_the_same_version_is_not_physically_equal() {
    let first = position(4, 1, 0);
    let other = first.moved_to(9, 9, 9).expect("valid moved position");
    assert_eq!(first, other);
    assert!(!<VersionPosition as IndexPosition>::tagged_same_physical(
        first.tag(IndexEntryKind::Modified),
        other.tag(IndexEntryKind::Modified)
    ));
}

#[test]
fn batch_start_is_a_member_zero_cutoff() {
    let version = batch(2, 2);
    let start = VersionPosition::batch_start(version, 3, address(1, 2, 100, 64))
        .expect("valid batch start");
    assert_eq!(start.operation_index(), 0, "sorts at member 0");
    assert_eq!(start.payload_crc(), 0);
    assert_eq!(start.offset(), 100);
    assert_eq!(start.len(), 64);

    let member_zero =
        VersionPosition::from_parts(version, 3, 120, 30, 0, 5).expect("valid member zero");
    assert_eq!(start, member_zero, "logically equal to member 0");
    assert!(
        !start.same_physical(&member_zero),
        "the anchor names the batch frame, not the member frame",
    );
    assert!(start.below(batch(3, 0)));
    assert!(!start.below(version), "the cut is exclusive");
}

#[test]
fn tombstone_sorts_after_every_member_of_its_batch() {
    let cut = batch(5, 7);
    let tombstone = VersionPosition::tombstone(cut);
    assert_eq!(tombstone.batch(), cut);
    assert_eq!(tombstone.operation_index(), (1u32 << 20) - 1);
    assert!(tombstone.is_valid());
    assert!(position(5, 7, (1u32 << 20) - 2) < tombstone);
    assert!(
        !tombstone.below(cut),
        "the placeholder is not below its cut"
    );
}

#[test]
fn cache_address_is_the_packed_address_and_length() {
    let position = position(1, 2, 3);
    let cache = CacheAddress::from(position);
    assert_eq!(
        cache.packed,
        position.location_id() as u64 * (1u64 << 45) + position.offset()
    );
    assert_eq!(cache.len, position.len());
    assert_eq!(position.cache_address(), cache);
    assert!(CacheAddress::new(1u32 << 19, 0, 1).is_err());
    assert!(CacheAddress::new(0, 1u64 << 45, 1).is_err());
    assert!(CacheAddress::new(0, 0, 1u32 << 30).is_err());
}

#[test]
fn resolve_address_uses_the_location_table() {
    let table = LocationTable::from_stored(
        &[StreamLocation {
            partition: 7,
            generation: 11,
        }],
        &[7],
    )
    .expect("location table");
    let position =
        VersionPosition::from_parts(batch(11, 1), 0, 4096, 64, 0, 0).expect("valid position");
    let resolved = position.resolve_address(&table).expect("resolves");
    assert_eq!(resolved.partition, 7);
    assert_eq!(resolved.segment_generation, 11);
    assert_eq!(resolved.offset, 4096);
    assert_eq!(resolved.len, 64);
    let missing = VersionPosition::from_parts(batch(11, 1), 1, 0, 1, 0, 0).expect("valid position");
    assert!(missing.resolve_address(&table).is_err());
}

#[test]
fn replay_member_checked_refuses_over_cap_frames() {
    let batch_address = address(1, 2, 100, 64);
    let descriptor = descriptor(12, 30);
    let cases = [
        (batch(u64::from(u32::MAX) + 1, 0), 0u32),
        (batch(1, 1u64 << 40), 0u32),
        (batch(1, 1), 1u32 << 20),
    ];
    for (batch, operation) in cases {
        let error =
            VersionPosition::member_checked(batch, 0, batch_address, operation, descriptor, 0)
                .expect_err("over-cap replay frame must fail closed");
        assert!(error.to_string().contains("cap"), "{error}");
    }
}
