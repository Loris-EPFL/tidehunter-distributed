//! Position ordering, flat codec, caps and sentinel contract.

use super::{
    LARGE_LEN, LEN_SLACK, MAX_EPOCH, MAX_LEN, MAX_LOCATION_ID, MAX_OFFSET, MAX_OPERATION_INDEX,
    MAX_SEQUENCE, TaggedVersionPosition, VersionPosition,
};
use crate::distributed::hybrid::location::{LocationTable, StreamLocation};
use crate::distributed::types::{
    BatchVersion, OwnerPosition, PhysicalValueAddress, RecordDescriptor, RecordKind,
};
use crate::wal::position::{IndexCut, IndexEntryKind, IndexPosition};
use bytes::{BufMut, BytesMut};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

mod access;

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
    // batch address 100 + in-batch member offset 12.
    assert_eq!(got.offset(), 112);
    assert_eq!(got.len(), 30);
    assert_eq!(got.location_id(), 3);
    assert_eq!(got.operation_index(), 7);
    assert_eq!(got.batch(), batch(1, 4));
}

#[test]
fn owner_dto_member_address_matches_the_published_position() {
    let batch_address = address(1, 2, 100, 64);
    let descriptor = descriptor(12, 30);
    let owner =
        OwnerPosition::member_address(batch_address, descriptor).expect("member address fits");
    let published = VersionPosition::member(batch(1, 4), 3, batch_address, 7, descriptor)
        .expect("valid position");
    assert_eq!(owner.offset, published.offset());
    assert_eq!(owner.len, published.len());
    assert_eq!(owner.partition, 1);
    assert_eq!(owner.segment_generation, 2);
}

#[test]
fn the_address_is_payload_not_identity() {
    let first = position(3, 9, 5);
    let moved = first.moved_to(2, 500, 30).expect("valid moved position");

    assert_eq!(first, moved);
    assert_eq!(first.cmp(&moved), std::cmp::Ordering::Equal);
    assert_eq!(hash_of(first), hash_of(moved));
    assert!(!first.same_physical(&moved));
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
fn flat_round_trip_is_24_bytes_for_every_kind() {
    assert_eq!(std::mem::size_of::<VersionPosition>(), 32);
    assert_eq!(std::mem::size_of::<TaggedVersionPosition>(), 40);
    assert_eq!(<VersionPosition as IndexPosition>::LENGTH, 24);

    let original = VersionPosition::from_parts(
        batch(MAX_EPOCH, MAX_SEQUENCE),
        MAX_LOCATION_ID,
        MAX_OFFSET,
        MAX_LEN,
        MAX_OPERATION_INDEX,
    )
    .expect("maximal fields fit");
    for kind in 0..4u8 {
        let mut buf = BytesMut::with_capacity(24);
        original.write_flat(kind, &mut buf);
        assert_eq!(buf.len(), 24, "flat row width");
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
        assert_eq!(decoded, original);
    }
}

#[test]
fn flat_tombstone_preserves_kind_and_is_not_a_live_key() {
    use crate::index::index_table::IndexTable;
    use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeyType};
    use minibytes::Bytes;

    let mut buf = BytesMut::with_capacity(24);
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
    let ks = shape.ks(KeySpace(0));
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
fn blob_round_trip_is_24_bytes_and_tombstone_sentinel_is_verbatim() {
    let original = position(9, 123, 456);
    let mut buf = BytesMut::with_capacity(24);
    original.write_blob(&mut buf);
    assert_eq!(buf.len(), 24);
    let mut row = &buf[..];
    let decoded = VersionPosition::read_blob(&mut row);
    assert!(row.is_empty());
    assert_eq!(decoded, original);
    assert_eq!(decoded.offset(), original.offset());
    assert_eq!(decoded.len(), original.len());

    let mut buf = BytesMut::with_capacity(24);
    VersionPosition::INVALID.write_blob(&mut buf);
    assert_eq!(buf.len(), 24);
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
            VersionPosition::from_parts(batch(MAX_EPOCH + 1, 0), 0, 0, 1, 0),
        ),
        (
            "sequence",
            VersionPosition::from_parts(batch(1, MAX_SEQUENCE + 1), 0, 0, 1, 0),
        ),
        (
            "operation",
            VersionPosition::from_parts(base, 0, 0, 1, MAX_OPERATION_INDEX + 1),
        ),
        (
            "length",
            VersionPosition::from_parts(base, 0, 0, MAX_LEN + 1, 0),
        ),
        (
            "location",
            VersionPosition::from_parts(base, MAX_LOCATION_ID + 1, 0, 1, 0),
        ),
        (
            "offset",
            VersionPosition::from_parts(base, 0, MAX_OFFSET + 1, 1, 0),
        ),
    ];
    for (field, result) in cases {
        let error = result.expect_err("cap overflow must fail closed");
        assert!(error.to_string().contains("cap"), "{field}: {error}");
    }
}

/// The row of one position, computed by hand from the layout.
#[test]
fn a_row_keeps_its_bytes() {
    let position = VersionPosition::from_parts(
        batch(0x2_0001, (1u64 << 48) | 5),
        3,
        (0x2001 << 45) | 0x10,
        0x1234,
        0xA_BCDE,
    )
    .expect("within the caps");
    let mut row = BytesMut::new();
    position.write_flat(IndexEntryKind::Modified.to_u8(), &mut row);
    let mut expected = BytesMut::new();
    expected.put_u64((3u64 << 45) | 0x10);
    let kind = u32::from(IndexEntryKind::Modified.to_u8());
    expected.put_u32((kind << 30) | (0x1234 << 5) | (0xA_BCDE >> 15));
    expected.put_u32((0x2001 << 18) | 0x2_0001);
    expected.put_u64_le((u64::from(0xA_BCDE_u32 & 0x7FFF) << 49) | (1 << 48) | 5);
    assert_eq!(&row[..], &expected[..]);
}

/// Encoding loses no field, and rows order as their versions do.
#[test]
fn random_rows_round_trip_and_keep_their_order() {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    let mut rng = StdRng::seed_from_u64(17);
    // Half of the draws near a cap or a field boundary.
    let mut pick = |max: u64| match rng.gen_range(0..4) {
        0 => rng.gen_range(0..=max.min(3)),
        1 => max - rng.gen_range(0..=max.min(3)),
        _ => rng.gen_range(0..=max),
    };
    let mut previous: Option<VersionPosition> = None;
    for _ in 0..20_000 {
        let (epoch, sequence) = (pick(MAX_EPOCH).max(1), pick(MAX_SEQUENCE));
        let location = u32::try_from(pick(u64::from(MAX_LOCATION_ID))).expect("location");
        let offset = pick(MAX_OFFSET);
        let len = u32::try_from(pick(u64::from(MAX_LEN))).expect("length");
        let operation = u32::try_from(pick(u64::from(MAX_OPERATION_INDEX))).expect("operation");
        let position =
            VersionPosition::from_parts(batch(epoch, sequence), location, offset, len, operation)
                .expect("within the caps");
        assert_eq!(position.batch(), batch(epoch, sequence));
        assert_eq!(position.location_id(), location);
        assert_eq!(position.offset(), offset);
        assert_eq!(position.operation_index(), operation);
        assert!(position.names_len(len as usize), "length {len}");
        assert!(
            position.max_len() >= len && position.max_len() - len <= LEN_SLACK,
            "length {len} is held as {}",
            position.max_len()
        );

        let mut row = BytesMut::new();
        position.write_flat(IndexEntryKind::Clean.to_u8(), &mut row);
        let (flat, _) = VersionPosition::read_flat(&mut &row[..]);
        let mut row = BytesMut::new();
        position.write_blob(&mut row);
        let blob = VersionPosition::read_blob(&mut &row[..]);
        for decoded in [flat, blob] {
            assert_eq!(decoded.batch(), position.batch());
            assert_eq!(decoded.operation_index(), operation);
            assert!(decoded.same_physical(&position), "{decoded:?} {position:?}");
        }
        assert!(
            position
                .with_address(position.address(), position.max_len())
                .same_physical(&position)
        );
        if let Some(previous) = previous {
            let key = |p: VersionPosition| (p.epoch(), p.sequence(), p.operation_index());
            assert_eq!(position.cmp(&previous), key(position).cmp(&key(previous)));
            assert_eq!(
                position.address().cmp(&previous.address()),
                (location, offset).cmp(&(previous.location_id(), previous.offset()))
            );
        }
        previous = Some(position);
    }
}

/// Lengths are exact below 16 MiB and bounded to 64 bytes from there on.
#[test]
fn a_position_holds_lengths_around_the_large_bound() {
    let held = |len: u32| {
        let position =
            VersionPosition::from_parts(batch(1, 1), 0, 0, len, 0).expect("within the caps");
        let mut row = BytesMut::new();
        position.write_flat(0, &mut row);
        let (decoded, _) = VersionPosition::read_flat(&mut &row[..]);
        assert_eq!(decoded.max_len(), position.max_len(), "length {len}");
        (position.exact_len(), position.max_len())
    };
    assert_eq!(held(LARGE_LEN - 1), (Some(LARGE_LEN - 1), LARGE_LEN - 1));
    assert_eq!(held(LARGE_LEN), (None, LARGE_LEN));
    assert_eq!(held(LARGE_LEN + 1), (None, LARGE_LEN + 64));
    assert_eq!(held(LARGE_LEN + 63), (None, LARGE_LEN + 64));
    assert_eq!(held(LARGE_LEN + 64), (None, LARGE_LEN + 64));
    let frame = u32::try_from(crate::distributed::MAX_FRAME_BYTES).expect("frame");
    assert_eq!(
        held(frame),
        (None, frame),
        "the largest frame is a multiple of 64"
    );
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
fn tagged_same_physical_distinguishes_kind_and_address() {
    let first = position(3, 9, 5);
    let a = first.tag(IndexEntryKind::Clean);
    assert!(!<VersionPosition as IndexPosition>::tagged_same_physical(
        a,
        first.tag(IndexEntryKind::Modified)
    ));
    // Physical identity is the address, not the logical version: a different
    // address is a different copy even at the same version.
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
    assert_eq!(start.offset(), 100);
    assert_eq!(start.len(), 64);

    let member_zero =
        VersionPosition::from_parts(version, 3, 120, 30, 0).expect("valid member zero");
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
        VersionPosition::from_parts(batch(11, 1), 0, 4096, 64, 0).expect("valid position");
    let resolved = position.resolve_address(&table).expect("resolves");
    assert_eq!(resolved.partition, 7);
    assert_eq!(resolved.segment_generation, 11);
    assert_eq!(resolved.offset, 4096);
    assert_eq!(resolved.len, 64);
    let missing = VersionPosition::from_parts(batch(11, 1), 1, 0, 1, 0).expect("valid position");
    assert!(missing.resolve_address(&table).is_err());
}

#[test]
fn replay_member_refuses_over_cap_frames() {
    let batch_address = address(1, 2, 100, 64);
    let descriptor = descriptor(12, 30);
    let cases = [
        (batch(MAX_EPOCH + 1, 0), 0u32),
        (batch(1, MAX_SEQUENCE + 1), 0u32),
        (batch(1, 1), MAX_OPERATION_INDEX + 1),
    ];
    for (batch, operation) in cases {
        let error = VersionPosition::member(batch, 0, batch_address, operation, descriptor)
            .expect_err("over-cap replay frame must fail closed");
        assert!(error.to_string().contains("cap"), "{error}");
    }
}
