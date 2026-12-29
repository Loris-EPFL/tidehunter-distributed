//! One operation of a batch and its native WAL entry.

use crate::cell::CellId;
use crate::crc::IntoBytesFixed;
use crate::db::WalEntry;
use crate::key_shape::KeySpace;
use bytes::BytesMut;
use minibytes::Bytes;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Mutation {
    Put {
        keyspace: KeySpace,
        key: Bytes,
        value: Bytes,
    },
    Delete {
        keyspace: KeySpace,
        key: Bytes,
    },
    /// Clear every key of the inclusive reduced-cell range at this version.
    /// Valid only as the sole member of a batch; it has no key or value.
    DropCells {
        keyspace: KeySpace,
        first_cell: CellId,
        last_cell: CellId,
    },
}

impl Mutation {
    pub fn keyspace(&self) -> KeySpace {
        match self {
            Self::Put { keyspace, .. }
            | Self::Delete { keyspace, .. }
            | Self::DropCells { keyspace, .. } => *keyspace,
        }
    }

    /// The key of a point member; `None` for `DropCells`.
    pub fn point_key(&self) -> Option<&Bytes> {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } => Some(key),
            Self::DropCells { .. } => None,
        }
    }

    /// Length of [`Self::native_entry`], without cloning the key and value.
    pub(crate) fn native_len(&self) -> usize {
        match self {
            Self::Put { key, value, .. } => WalEntry::record_len(key, value),
            Self::Delete { key, .. } => WalEntry::remove_len(key),
            Self::DropCells { .. } => self.native_entry().len(),
        }
    }

    /// Writes [`Self::native_entry`], without cloning the key and value.
    pub(super) fn write_native(&self, buf: &mut BytesMut) {
        match self {
            Self::Put {
                keyspace,
                key,
                value,
            } => WalEntry::write_record(buf, *keyspace, key, value, false),
            Self::Delete { keyspace, key } => WalEntry::write_remove(buf, *keyspace, key),
            Self::DropCells { .. } => self.native_entry().write_into_bytes(buf),
        }
    }

    fn native_entry(&self) -> WalEntry {
        match self {
            Self::Put {
                keyspace,
                key,
                value,
            } => WalEntry::Record(*keyspace, key.clone(), value.clone(), false),
            Self::Delete { keyspace, key } => WalEntry::Remove(*keyspace, key.clone()),
            Self::DropCells {
                keyspace,
                first_cell,
                last_cell,
            } => WalEntry::DropCells(*keyspace, first_cell.clone(), last_cell.clone()),
        }
    }
}
