//! Frozen location table for the V5 hybrid index.
//!
//! A V5 index row names its owner stream by a 19-bit location ID instead of
//! carrying `(partition, generation)` in every row. The table is built at open
//! from the stored control-region table plus the retained manifest streams and
//! the serving generation, then frozen for the open lifetime (only the retired
//! starts rise). IDs are append-only and never reused: trimming a generation
//! keeps its row so an old index row can never resolve to a different stream.
//!
//! The read path resolves a location ID with one array load. The reverse map
//! is used only at the cold boundaries (publication, replay, relocation) that
//! translate an owner `(partition, generation)` to a location ID.

use crate::distributed::remote_db::pending_read::PositionHashBuilder;
use crate::distributed::storage::LocalDbError;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// 19-bit location ID bound: 524,288 distinct `(partition, generation)` streams.
/// IDs are never reused and every open that stores a region takes one per
/// owner, so a database has `524,288 / owners` such opens: 16,384 at 32 owners.
pub(crate) const MAX_LOCATIONS: usize = 1 << 19;
/// Largest valid location ID.
pub(crate) const MAX_LOCATION_ID: u32 = (MAX_LOCATIONS - 1) as u32;
/// Bits of the packed address reserved for the stream offset.
pub(crate) const OFFSET_BITS: u32 = 45;
/// Largest valid stream offset (32 TiB per stream).
pub(crate) const MAX_OFFSET: u64 = (1u64 << OFFSET_BITS) - 1;

/// One persisted location-table row: the owner stream a location ID names.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StreamLocation {
    pub partition: u32,
    pub generation: u64,
}

/// One in-memory location-table row, with the owner lane index resolved from
/// the configured partitions at open.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocationEntry {
    pub partition: u32,
    pub generation: u64,
    pub owner_slot: u32,
}

/// Location table shared by the index, the read path and relocation. Its rows
/// are immutable; only the retired starts rise.
#[doc(hidden)]
#[derive(Debug)]
pub struct LocationTable {
    entries: Vec<LocationEntry>,
    reverse: HashMap<(u32, u64), u32, PositionHashBuilder>,
    /// Per location ID, the stored callback start of its stream: relocation may
    /// have deleted its files below it. `u64::MAX` for a trimmed stream.
    retired_starts: Box<[AtomicU64]>,
}

impl LocationTable {
    /// Builds a frozen table from the persisted rows and the configured owner
    /// partitions. Fails closed on an over-bound table, a duplicate stream, or
    /// a row naming a partition this database does not configure.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn from_stored(
        stored: &[StreamLocation],
        partitions: &[u32],
    ) -> Result<Self, LocalDbError> {
        LocationTableBuilder::new(stored.to_vec())?.freeze_inner(partitions)
    }

    /// Raises the retired start of a stream. The caller has stored `start` in
    /// the manifest, and no file below it is deleted before this returns.
    pub(crate) fn raise_retired_start(&self, partition: u32, generation: u64, start: u64) {
        if let Some(id) = self.location_id(partition, generation) {
            // Release: pairs with the load of a read that found the file gone.
            self.retired_starts[id as usize].fetch_max(start, Ordering::Release);
        }
    }

    /// Whether `offset` of the stream `id` is below its retired start: a record
    /// that is not there was reclaimed, so it is absent, not lost.
    pub(crate) fn below_retired_start(&self, id: u32, offset: u64) -> bool {
        self.retired_starts
            .get(id as usize)
            .is_some_and(|start| offset < start.load(Ordering::Acquire))
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// One array load: the stream a location ID names.
    pub fn resolve(&self, id: u32) -> Option<&LocationEntry> {
        self.entries.get(id as usize)
    }

    /// One array load: the owner lane index a location ID names.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn owner_slot(&self, id: u32) -> Option<usize> {
        self.entries
            .get(id as usize)
            .map(|entry| entry.owner_slot as usize)
    }

    /// Cold reverse lookup: the location ID of an owner stream.
    pub fn location_id(&self, partition: u32, generation: u64) -> Option<u32> {
        self.reverse.get(&(partition, generation)).copied()
    }

    /// The persisted rows, in ID order.
    pub(crate) fn stored(&self) -> Vec<StreamLocation> {
        self.entries
            .iter()
            .map(|entry| StreamLocation {
                partition: entry.partition,
                generation: entry.generation,
            })
            .collect()
    }
}

/// Append-only builder used at open to add the retained manifest streams and
/// the serving generation to the stored table.
#[derive(Debug)]
pub(crate) struct LocationTableBuilder {
    stored: Vec<StreamLocation>,
    reverse: HashMap<(u32, u64), u32, PositionHashBuilder>,
}

impl LocationTableBuilder {
    pub(crate) fn new(stored: Vec<StreamLocation>) -> Result<Self, LocalDbError> {
        if stored.len() > MAX_LOCATIONS {
            return Err(LocalDbError::new(format!(
                "location table names {} streams; the 19-bit bound is {MAX_LOCATIONS}",
                stored.len()
            )));
        }
        let mut reverse = HashMap::with_capacity_and_hasher(stored.len(), PositionHashBuilder);
        for (index, location) in stored.iter().enumerate() {
            let id =
                u32::try_from(index).map_err(|_| LocalDbError::new("location id exceeds u32"))?;
            if reverse
                .insert((location.partition, location.generation), id)
                .is_some()
            {
                return Err(LocalDbError::new(format!(
                    "location table names stream ({}, {}) more than once",
                    location.partition, location.generation
                )));
            }
        }
        Ok(Self { stored, reverse })
    }

    /// Returns the existing ID for `(partition, generation)` or appends a new
    /// one. Fails closed at the 19-bit bound; never truncates or reuses.
    pub(crate) fn allocate(
        &mut self,
        partition: u32,
        generation: u64,
    ) -> Result<u32, LocalDbError> {
        if let Some(id) = self.reverse.get(&(partition, generation)) {
            return Ok(*id);
        }
        if self.stored.len() >= MAX_LOCATIONS {
            return Err(LocalDbError::new(format!(
                "location table exhausted: cannot allocate a 19-bit id for stream \
                 ({partition}, {generation})"
            )));
        }
        let id = u32::try_from(self.stored.len())
            .map_err(|_| LocalDbError::new("location id exceeds u32"))?;
        self.stored.push(StreamLocation {
            partition,
            generation,
        });
        self.reverse.insert((partition, generation), id);
        Ok(id)
    }

    pub(crate) fn freeze(self, partitions: &[u32]) -> Result<Arc<LocationTable>, LocalDbError> {
        Ok(Arc::new(self.freeze_inner(partitions)?))
    }

    fn freeze_inner(self, partitions: &[u32]) -> Result<LocationTable, LocalDbError> {
        let mut entries = Vec::with_capacity(self.stored.len());
        for (index, location) in self.stored.iter().enumerate() {
            let owner_slot = partitions
                .iter()
                .position(|partition| *partition == location.partition)
                .ok_or_else(|| {
                    LocalDbError::new(format!(
                        "location {index} names owner partition {} which this database does not \
                         configure",
                        location.partition
                    ))
                })?;
            entries.push(LocationEntry {
                partition: location.partition,
                generation: location.generation,
                owner_slot: u32::try_from(owner_slot)
                    .map_err(|_| LocalDbError::new("owner slot exceeds u32"))?,
            });
        }
        Ok(LocationTable {
            retired_starts: entries.iter().map(|_| AtomicU64::new(0)).collect(),
            entries,
            reverse: self.reverse,
        })
    }
}

#[cfg(test)]
mod tests;
