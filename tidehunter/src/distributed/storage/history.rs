//! Bounded in-memory window of the owner's recent batches, in file order.
//!
//! WAL replay is the only history (Tidehunter §§3.3–3.4: snapshot position plus
//! replay of the suffix). The window answers the version check of adoption and
//! of the recovery scan and counts the batches of the stream. It is never
//! persisted and holds no values and no record descriptors.
use super::*;
use crate::distributed::remote_db::pending_read::PositionHashBuilder;
use std::collections::{HashMap, VecDeque};

pub const WAL_REPLAY_WINDOW_BATCHES: usize = 4096;

#[derive(Clone, Copy, Debug)]
pub(crate) struct HistoryRoot {
    /// Batches of the stream, evicted ones included.
    pub(crate) count: usize,
    /// End of the last group.
    pub(crate) end: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct HistoryRecord {
    pub(crate) receipt: AppendedBatch,
    pub(crate) group_end: u64,
}

pub(crate) struct History {
    entries: VecDeque<HistoryRecord>,
    /// Version sequence to ordinal; a log holds one epoch.
    versions: HashMap<u64, usize, PositionHashBuilder>,
    root: HistoryRoot,
}

impl History {
    pub(crate) fn new() -> Self {
        Self {
            entries: VecDeque::with_capacity(WAL_REPLAY_WINDOW_BATCHES),
            versions: HashMap::with_capacity_and_hasher(
                WAL_REPLAY_WINDOW_BATCHES,
                PositionHashBuilder,
            ),
            root: HistoryRoot { count: 0, end: 0 },
        }
    }

    pub(crate) fn root(&self) -> HistoryRoot {
        self.root
    }

    /// Appends one group. A version still in the window refuses the whole group.
    pub(crate) fn append(
        &mut self,
        receipts: &[AppendedBatch],
        group_end: u64,
    ) -> Result<(), StorageError> {
        if receipts
            .iter()
            .any(|receipt| self.version(receipt.version()).is_some())
        {
            return Err(StorageError::Invalid("duplicate history radix authority"));
        }
        for &receipt in receipts {
            if self.entries.len() == WAL_REPLAY_WINDOW_BATCHES
                && let Some(oldest) = self.entries.pop_front()
            {
                self.versions.remove(&oldest.receipt.version().sequence);
            }
            self.versions
                .insert(receipt.version().sequence, self.root.count);
            self.entries.push_back(HistoryRecord { receipt, group_end });
            self.root.count += 1;
        }
        self.root.end = group_end;
        Ok(())
    }

    /// Ordinal of the oldest batch in the window.
    pub(crate) fn base(&self) -> usize {
        self.root.count - self.entries.len()
    }

    pub(crate) fn at(&self, ordinal: usize) -> Result<HistoryRecord, StorageError> {
        let index = ordinal
            .checked_sub(self.base())
            .ok_or(StorageError::Invalid(
                "receipt ordinal outside the replay window",
            ))?;
        self.entries
            .get(index)
            .copied()
            .ok_or(StorageError::Invalid("missing receipt ordinal authority"))
    }

    /// The batch of `version`, while it is in the window.
    pub(crate) fn version(&self, version: BatchVersion) -> Option<HistoryRecord> {
        let ordinal = *self.versions.get(&version.sequence)?;
        self.at(ordinal)
            .ok()
            .filter(|record| record.receipt.version() == version)
    }

    /// The newest batch of an operation id.
    #[cfg(test)]
    pub(crate) fn newest(&self, id: BatchId) -> Option<HistoryRecord> {
        self.entries
            .iter()
            .rev()
            .find(|record| record.receipt.id() == id)
            .copied()
    }
}
