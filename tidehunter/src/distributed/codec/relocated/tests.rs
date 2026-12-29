//! Relocated-copy batches: round trip, byte identity of members, and the
//! members a relocated batch refuses.

use super::super::{BatchId, BatchVersion, MEMBER_HEADER_LEN};
use super::*;
use crate::cell::CellId;
use crate::distributed::frame::{Stream, batch_header, parse_batch_header};
use crate::key_shape::{KeySpace, KeyType};

impl CompleteBatch {
    /// Encodes `mutations` (all `Put`) as a relocated-copy batch. Same
    /// validation and limits as [`CompleteBatch::new`].
    ///
    /// # Errors
    /// Any `new` error, or `InvalidMutation` for a non-`Put` member.
    pub(crate) fn new_relocated(
        shape: &KeyShape,
        database: [u8; 16],
        version: BatchVersion,
        mutations: Vec<Mutation>,
        limits: BatchLimits,
    ) -> Result<Self, CodecError> {
        check_members(Kind::Relocated, &mutations)?;
        let size = Self::encoded_len_for_mutations(shape, &mutations, limits)?;
        Self::encode_validated(database, version, &mutations, size, Kind::Relocated)
    }
}

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

fn limits() -> BatchLimits {
    BatchLimits {
        max_operations: 32,
        max_encoded_bytes: 4096,
    }
}

fn version() -> BatchVersion {
    BatchVersion {
        epoch: 4,
        sequence: 9,
    }
}

fn id() -> BatchId {
    BatchId::of_version([1; 16], version())
}

fn stream() -> Stream {
    Stream {
        database: [1; 16],
        partition: 0,
        epoch: 4,
    }
}

/// `batch` with the kind in its header replaced.
fn with_kind(batch: &CompleteBatch, kind: Kind) -> Vec<u8> {
    let mut bytes = batch.encoded().to_vec();
    let (sequence, _, count) = parse_batch_header(&bytes).unwrap();
    bytes[..HEADER_LEN].copy_from_slice(&batch_header(sequence, kind, count));
    bytes
}

fn put(key: &'static [u8; 4], value: &'static [u8]) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key[..].into(),
        value: value.into(),
    }
}

/// The member payload after its 8-byte header: what the record CRC covers.
fn payload(batch: &CompleteBatch, operation: usize) -> Vec<u8> {
    let descriptor = batch.record_descriptors()[operation];
    let start = descriptor.offset as usize + MEMBER_HEADER_LEN;
    batch.encoded()[start..descriptor.offset as usize + descriptor.len as usize].to_vec()
}

#[test]
fn the_kind_values_are_frozen() {
    // The top two bits of the word after the sequence, as written to the log.
    assert_eq!(Kind::Point as u32, 0);
    assert_eq!(Kind::DropCells as u32, 1);
    assert_eq!(Kind::Relocated as u32, 2);
    let copy = CompleteBatch::new_relocated(
        &shape(),
        id().database,
        version(),
        vec![put(b"key1", b"v")],
        limits(),
    )
    .unwrap();
    assert_eq!(&copy.encoded()[8..12], &(2u32 << 30 | 1).to_be_bytes());
    let plain = CompleteBatch::new(
        &shape(),
        id().database,
        version(),
        vec![put(b"key1", b"v")],
        limits(),
    )
    .unwrap();
    assert_eq!(&plain.encoded()[8..12], &1u32.to_be_bytes());
}

#[test]
fn the_flag_survives_encode_decode_and_canonical_ownership() {
    let mutations = vec![put(b"key1", b"first"), put(b"key2", b"second")];
    let copy = CompleteBatch::new_relocated(
        &shape(),
        id().database,
        version(),
        mutations.clone(),
        limits(),
    )
    .unwrap();
    assert!(copy.is_relocated());
    let decoded =
        CompleteBatch::decode(&shape(), &stream(), copy.encoded().clone(), limits()).unwrap();
    assert!(decoded.is_relocated());
    assert_eq!(decoded.mutations(), mutations.as_slice());
    let owned = CompleteBatch::decode_owned(&shape(), &stream(), copy.encoded().to_vec(), limits())
        .unwrap();
    assert!(owned.is_relocated());
    // The same members as a point batch carry no marker.
    let plain =
        CompleteBatch::new(&shape(), id().database, version(), mutations, limits()).unwrap();
    assert!(!plain.is_relocated());
    assert!(
        !CompleteBatch::decode(&shape(), &stream(), plain.encoded().clone(), limits())
            .unwrap()
            .is_relocated()
    );
}

#[test]
fn a_copy_member_payload_is_byte_identical_to_its_source_member() {
    // The source member lives in an ordinary batch at one version, its copy in a
    // relocated batch at a later one: the record the index CRC covers is the same.
    let source = CompleteBatch::new(
        &shape(),
        id().database,
        version(),
        vec![put(b"key1", b"unused"), put(b"key2", b"the value")],
        limits(),
    )
    .unwrap();
    let later = BatchVersion {
        epoch: 4,
        sequence: 40,
    };
    let copy = CompleteBatch::new_relocated(
        &shape(),
        [1; 16],
        later,
        vec![put(b"key2", b"the value")],
        limits(),
    )
    .unwrap();
    assert_eq!(payload(&source, 1), payload(&copy, 0));
    assert_eq!(
        crc32fast::hash(&payload(&source, 1)),
        crc32fast::hash(&payload(&copy, 0))
    );
}

#[test]
fn only_put_members_are_accepted() {
    let delete = Mutation::Delete {
        keyspace: KeySpace(0),
        key: b"key1"[..].into(),
    };
    assert_eq!(
        CompleteBatch::new_relocated(
            &shape(),
            id().database,
            version(),
            vec![put(b"key2", b"v"), delete.clone()],
            limits()
        )
        .unwrap_err(),
        CodecError::InvalidMutation
    );
    let drop = Mutation::DropCells {
        keyspace: KeySpace(0),
        first_cell: CellId::Integer(0),
        last_cell: CellId::Integer(0),
    };
    assert_eq!(
        CompleteBatch::new_relocated(&shape(), id().database, version(), vec![drop], limits())
            .unwrap_err(),
        CodecError::InvalidMutation
    );
    assert_eq!(
        CompleteBatch::new_relocated(&shape(), id().database, version(), vec![], limits())
            .unwrap_err(),
        CodecError::InvalidOperationCount
    );
    // Forged: a point batch with a tombstone whose header says "relocated" is
    // refused at decode, not skipped.
    let plain =
        CompleteBatch::new(&shape(), id().database, version(), vec![delete], limits()).unwrap();
    let bytes = with_kind(&plain, Kind::Relocated);
    assert_eq!(
        CompleteBatch::decode(&shape(), &stream(), bytes.into(), limits()).unwrap_err(),
        CodecError::InvalidMutation
    );
}

#[test]
fn an_unknown_kind_is_refused() {
    let plain = CompleteBatch::new(
        &shape(),
        id().database,
        version(),
        vec![put(b"key1", b"v")],
        limits(),
    )
    .unwrap();
    let mut bytes = plain.encoded().to_vec();
    bytes[8..12].copy_from_slice(&(3u32 << 30 | 1).to_be_bytes());
    assert_eq!(
        CompleteBatch::decode(&shape(), &stream(), bytes.into(), limits()).unwrap_err(),
        CodecError::InvalidFormat
    );
}
