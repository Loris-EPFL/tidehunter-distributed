use std::cmp::Ordering;
use std::ops::Range;

use minibytes::Bytes;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use super::levels::INLINE_LEVELS;
use super::lookup_header::LookupHeaderIndex;
use super::uniform_lookup::UniformLookupIndex;
use crate::metrics::{Metrics, TimerExt};
use crate::wal::position::{IndexPosition, WalPosition};
use crate::{index::index_table::IndexTable, key_shape::KeySpaceDesc, lookup::RandomRead};

/// Per-iterator cache for on-disk index reads.
///
/// Stores the last-read data buffer so that sequential iteration can reuse it
/// across consecutive `next_entry_unloaded` calls without issuing redundant
/// disk reads.  The `position` field is compared against the current cell's
/// `WalPosition` to detect flushes that invalidate the cached data.
pub enum IndexIterCache {
    LookupHeader {
        /// WAL position of the index snapshot this buffer came from.
        position: WalPosition,
        /// Which micro-cell's data is stored in `buffer`.
        micro_cell: usize,
        /// The raw micro-cell data buffer (key+WalPosition entries).
        buffer: Bytes,
        /// Entry-index within `buffer` of the last key returned to the caller.
        /// Allows O(1) sequential lookup: the next key is at `last_returned_pos ± 1`.
        last_returned_pos: usize,
    },
    UniformLookup {
        /// WAL position of the index snapshot this buffer came from.
        position: WalPosition,
        /// Byte range `[from_offset, to_offset)` within the index file.
        from_offset: usize,
        to_offset: usize,
        /// The window data buffer.
        buffer: Bytes,
        /// Entry-index within `buffer` of the last key returned to the caller.
        last_returned_pos: usize,
    },
}

impl IndexIterCache {
    pub fn position(&self) -> WalPosition {
        match self {
            IndexIterCache::LookupHeader { position, .. } => *position,
            IndexIterCache::UniformLookup { position, .. } => *position,
        }
    }
}

/// Per-level iterator caches — one `IndexIterCache` slot per LSM level in a
/// cell. The k-way merge in `LargeTable::next_in_cell` walks multiple on-disk
/// blobs (L0, L1, ...) and each needs its own cache slot to avoid thrashing.
///
/// Inline capacity is `INLINE_LEVELS`, matching the two-level default policy.
#[derive(Default)]
pub struct IndexIterCaches {
    slots: SmallVec<[Option<IndexIterCache>; INLINE_LEVELS]>,
}

impl IndexIterCaches {
    pub fn new() -> Self {
        Self::default()
    }

    /// Drops all cached buffers. Called when the iterator moves to a new cell
    /// or changes bounds/direction.
    pub fn clear(&mut self) {
        self.slots.clear();
    }

    /// Returns a mutable reference to the cache slot for the given level,
    /// growing the underlying vec as needed.
    pub fn slot_mut(&mut self, level: usize) -> &mut Option<IndexIterCache> {
        if level >= self.slots.len() {
            self.slots.resize_with(level + 1, || None);
        }
        &mut self.slots[level]
    }
}

pub const HEADER_ELEMENTS: usize = 128;
pub const HEADER_ELEMENT_SIZE: usize = 8;
pub const HEADER_SIZE: usize = HEADER_ELEMENTS * HEADER_ELEMENT_SIZE;
pub const PREFIX_LENGTH: usize = 8; // prefix of key used to estimate position in file, in bytes

pub trait IndexFormat {
    /// Serialize `table` as an on-disk index blob. Any `Removed` entries in
    /// `table` are persisted as tombstones (the `P::INVALID` position). Callers
    /// that want to strip tombstones (deepest LSM level) should call
    /// `IndexTable::clean_self` first.
    fn serialize_index<P: IndexPosition>(&self, table: &IndexTable<P>, ks: &KeySpaceDesc) -> Bytes;
    fn deserialize_index<P: IndexPosition>(&self, ks: &KeySpaceDesc, b: Bytes) -> IndexTable<P>;
    fn lookup_unloaded<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        key: &[u8],
        metrics: &Metrics,
    ) -> Option<P>;

    /// Find the next entry in the index after the given key in the specified direction.
    /// If prev is None, returns the first entry in forward direction or last entry in backward direction.
    ///
    /// `position` is the index-WAL position of the on-disk index snapshot; it
    /// is stored in the cache and used to detect staleness if a flush occurs
    /// between calls.
    ///
    /// `cache` is an in/out parameter that carries a data buffer across calls.
    /// On a cache hit the buffer is searched without issuing any disk I/O.
    /// On a cache miss the implementation reads from disk and updates `cache`.
    /// Callers must set `*cache = None` when moving to a different cell.
    #[allow(clippy::too_many_arguments)]
    fn next_entry_unloaded<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        prev: Option<&[u8]>,
        direction: Direction,
        metrics: &Metrics,
        position: WalPosition,
        cache: &mut Option<IndexIterCache>,
    ) -> Option<(Bytes, P)>;

    #[cfg(any(test, feature = "test_methods"))]
    /// Test method that cleans index before serializing.
    fn clean_serialize_index<P: IndexPosition>(
        &self,
        table: &mut IndexTable<P>,
        ks: &KeySpaceDesc,
    ) -> Bytes {
        table.clean_self();
        self.serialize_index(table, ks)
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub enum IndexFormatType {
    #[default]
    Header,
    Uniform(UniformLookupIndex),
}

impl IndexFormat for IndexFormatType {
    fn serialize_index<P: IndexPosition>(&self, table: &IndexTable<P>, ks: &KeySpaceDesc) -> Bytes {
        match self {
            IndexFormatType::Header => LookupHeaderIndex.serialize_index(table, ks),
            IndexFormatType::Uniform(index) => index.serialize_index(table, ks),
        }
    }

    fn deserialize_index<P: IndexPosition>(&self, ks: &KeySpaceDesc, b: Bytes) -> IndexTable<P> {
        match self {
            IndexFormatType::Header => LookupHeaderIndex.deserialize_index(ks, b),
            IndexFormatType::Uniform(index) => index.deserialize_index(ks, b),
        }
    }

    fn lookup_unloaded<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        key: &[u8],
        metrics: &Metrics,
    ) -> Option<P> {
        match self {
            IndexFormatType::Header => LookupHeaderIndex.lookup_unloaded(ks, reader, key, metrics),
            IndexFormatType::Uniform(index) => index.lookup_unloaded(ks, reader, key, metrics),
        }
    }

    fn next_entry_unloaded<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        prev: Option<&[u8]>,
        direction: Direction,
        metrics: &Metrics,
        position: WalPosition,
        cache: &mut Option<IndexIterCache>,
    ) -> Option<(Bytes, P)> {
        match self {
            IndexFormatType::Header => LookupHeaderIndex
                .next_entry_unloaded(ks, reader, prev, direction, metrics, position, cache),
            IndexFormatType::Uniform(index) => {
                index.next_entry_unloaded(ks, reader, prev, direction, metrics, position, cache)
            }
        }
    }
}

/// Direction for index navigation
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Direction {
    Forward,
    Backward,
}

impl Direction {
    pub fn from_bool(reverse: bool) -> Self {
        if reverse {
            Self::Backward
        } else {
            Self::Forward
        }
    }

    pub fn first_in_range(&self, range: Range<usize>) -> usize {
        match self {
            Self::Forward => range.start,
            Self::Backward => range.end - 1,
        }
    }
}

/// Performs a comprehensive binary search on a buffer of key-value entries.
/// Each entry consists of a key followed by a WalPosition.
///
/// # Arguments
/// * `buffer` - The buffer containing the entries
/// * `key` - The key to search for
/// * `element_size` - The size of each full entry (key + position)
/// * `key_size` - The size of just the key portion
/// * `metrics` - Metrics to track performance
///
/// # Returns
/// * `(found_pos, insertion_point, position)` where:
///   - `insertion_point` is where the key would be inserted
///   - `position` is Some(WalPosition) if key is found, None otherwise
pub fn binary_search<P: IndexPosition>(
    buffer: &[u8],
    key: &[u8],
    element_size: usize,
    key_size: usize,
    metrics: &Metrics,
) -> (Option<usize>, usize, Option<P>) {
    if buffer.is_empty() {
        return (None, 0, None);
    }
    let _timer = metrics.lookup_scan_mcs.clone().mcs_timer();

    let count = buffer.len() / element_size;
    assert!(count > 0);

    let mut left = 0;
    let mut right = count - 1;
    let mut found_pos = None;

    while left <= right {
        let mid = left + (right - left) / 2;
        let entry_start = mid * element_size;
        let entry_key = &buffer[entry_start..entry_start + key_size];

        match entry_key.cmp(key) {
            Ordering::Equal => {
                found_pos = Some(mid);
                break;
            }
            Ordering::Less => left = mid + 1,
            Ordering::Greater => {
                if mid == 0 {
                    break;
                }
                right = mid - 1;
            }
        }
    }

    let position = found_pos.map(|pos| {
        let entry_start = pos * element_size;
        let pos_slice = &buffer[(entry_start + key_size)..(entry_start + element_size)];
        P::read_blob_exact(pos_slice)
    });

    (found_pos, left, position)
}

#[cfg(test)]
pub mod test;
