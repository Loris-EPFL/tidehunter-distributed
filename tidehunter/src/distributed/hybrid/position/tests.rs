//! Position ordering, flat codec, caps and sentinel contract.

use super::{
    LARGE_LEN, LEN_SLACK, MAX_EPOCH, MAX_LEN, MAX_LOCATION_ID, MAX_OFFSET, MAX_OPERATION_INDEX,
    MAX_SEQUENCE, TaggedVersionPosition, VersionPosition,
};
use crate::distributed::hybrid::location::{LocationTable, StreamLocation};
use crate::distributed::types::{
    BatchVersion, OwnerPosition, PhysicalValueAddress, RecordDescriptor, RecordKind,
};
use crate::index::index_table::IndexEntryKind;
use crate::index::position::{IndexCut, IndexPosition, TaggedPosition};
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
