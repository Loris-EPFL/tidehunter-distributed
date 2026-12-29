//! The form of a batch that replay needs: its members without their values.
//!
//! The owner reads and checks its WAL, as native replay does. The index stores
//! positions and never reads a value, so the owner sends per member the record
//! length, the entry length and the native entry without its value. A
//! `DropCells` batch sends its whole entry, a relocation copy nothing.

use super::{
    BatchDescriptors, CodecError, CompleteBatch, Cursor, HEADER_LEN, MEMBER_HEADER_LEN, Mutation,
    RecordDescriptor, decode_native, describe_mutation, drop_cells,
};
use crate::cell::CellId;
use crate::key_shape::{KeyShape, KeySpace};
use bytes::BufMut;
use minibytes::Bytes;

/// What replay applies for one batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReplayBatch {
    /// Older values copied to a new place: the index keeps the originals.
    Relocated,
    /// A point batch. A `Put` value is empty; the descriptor has its length.
    Points(Vec<(RecordDescriptor, Mutation)>),
    /// A range clear, always alone in its batch.
    DropCells(KeySpace, CellId, CellId),
}

impl CompleteBatch {
    /// The members of this batch without their values, for
    /// [`ReplayBatch::decode`]. At most as long as the batch itself.
    pub(crate) fn replay_bytes(&self) -> Vec<u8> {
        if self.is_relocated() {
            return Vec::new();
        }
        let mut bytes = Vec::new();
        let mut member = |record_len: u32, entry: &[u8]| {
            bytes.put_u32(record_len);
            // An entry lies inside its batch, whose length fits `u32`.
            bytes.put_u32(entry.len() as u32);
            bytes.put_slice(entry);
        };
        match &self.descriptors {
            BatchDescriptors::Points(descriptors) => {
                for descriptor in descriptors {
                    let start = descriptor.offset as usize;
                    member(
                        descriptor.len,
                        &self.encoded
                            [start + MEMBER_HEADER_LEN..start + descriptor.value_offset as usize],
                    );
                }
            }
            BatchDescriptors::DropCells(_) => member(
                (self.encoded.len() - HEADER_LEN) as u32,
                &self.encoded[HEADER_LEN + MEMBER_HEADER_LEN..],
            ),
        }
        bytes
    }
}

impl ReplayBatch {
    /// Decodes [`CompleteBatch::replay_bytes`] of a batch of `batch_len`
    /// encoded bytes. The keys and cells pass the codec's own checks against
    /// `shape`, and the record lengths must add up to the batch length, so
    /// every member position lies inside the batch.
    pub(crate) fn decode(
        shape: &KeyShape,
        bytes: Vec<u8>,
        batch_len: u32,
    ) -> Result<Self, CodecError> {
        if bytes.is_empty() {
            return Ok(Self::Relocated);
        }
        let bytes = Bytes::from(bytes);
        let mut cursor = Cursor::new(&bytes);
        let mut members = Vec::new();
        let mut offset = HEADER_LEN as u64;
        while cursor.position < bytes.len() {
            let record_len = cursor.u32()?;
            let entry_len = cursor.u32()? as usize;
            let start = cursor.position;
            let entry = cursor.take(entry_len)?;
            let end = offset + u64::from(record_len);
            if end > u64::from(batch_len) {
                return Err(CodecError::TrailingBytes);
            }
            if entry.first() == Some(&drop_cells::TAG) {
                let alone = members.is_empty() && cursor.position == bytes.len();
                if !alone {
                    return Err(CodecError::DropCellsNotSingleton);
                }
                let whole = record_len as usize == MEMBER_HEADER_LEN + entry_len
                    && end == u64::from(batch_len);
                let Mutation::DropCells {
                    keyspace,
                    first_cell,
                    last_cell,
                } = drop_cells::decode_native(shape, entry)?
                else {
                    return Err(CodecError::InvalidMutation);
                };
                return if whole {
                    Ok(Self::DropCells(keyspace, first_cell, last_cell))
                } else {
                    Err(CodecError::InvalidMutation)
                };
            }
            let mutation = decode_native(shape, &bytes.slice(start..start + entry_len))?;
            let mut descriptor =
                describe_mutation(members.len() as u32, offset as usize, &mutation)
                    .ok_or(CodecError::InvalidMutation)?;
            // The owner cut the value: the record's length covers it.
            let value_len = record_len
                .checked_sub(descriptor.value_offset)
                .ok_or(CodecError::InvalidMutation)?;
            match &mutation {
                Mutation::Put { value, .. } if value.is_empty() => {}
                Mutation::Delete { .. } if value_len == 0 => {}
                _ => return Err(CodecError::InvalidMutation),
            }
            descriptor.len = record_len;
            descriptor.value_len = value_len;
            members.push((descriptor, mutation));
            offset = end;
        }
        if offset != u64::from(batch_len) {
            return Err(CodecError::Truncated);
        }
        Ok(Self::Points(members))
    }
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
