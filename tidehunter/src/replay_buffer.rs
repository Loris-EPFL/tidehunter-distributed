//! Replay accumulator that batches per-cell writes during `Db::replay_wal`.
//!
//! The replay loop is single-threaded and processes WAL records in strictly
//! monotonically-increasing offset order. Two properties of replay make a
//! local-buffer approach worthwhile:
//!
//!   1. **No reads.** `entry.data` is write-only during replay (no concurrent
//!      reads, no auto-load of L0). So we can defer all storage updates
//!      until the end of replay.
//!   2. **Sequential, monotonic WAL.** Each record's position is strictly
//!      greater than the previous one. Per-cell writes accumulate in
//!      insertion order in a `Vec`; a single sort + dedup pass at the end
//!      resolves overwrites (latest position wins per key). And because
//!      entries are pushed in WAL order, `entries[0]` carries the earliest
//!      position observed for the cell — `mark_dirty`'s "first dirty
//!      position" invariant falls out for free.
//!
//! Per-keyspace storage is dispatched on the key shape:
//!   - **Uniform** keyspaces have dense integer cell IDs in `0..num_cells`.
//!     Storage is `Vec<CellReplayBuffer>` pre-sized to `num_cells`, each slot
//!     starting as an empty `Vec`. Direct array indexing, zero hashing on
//!     the hot path; cells never written to stay empty and get filtered out
//!     at drain time.
//!   - **PrefixedUniform** keyspaces have bytes-based cell IDs (variable
//!     prefix). Storage is `HashMap<CellId, CellReplayBuffer>`.
//!
//! End of replay drains the buffer via
//! [`crate::large_table::LargeTable::apply_replay_buffer`], which takes each
//! cell's row lock exactly once (compare: the per-record path takes the row
//! lock for every WAL record). Per-cell entries are sorted, deduped, and
//! converted to the flat buffer format in one shot.
//!
//! A WAL larger than the host's memory cannot be buffered whole, so the
//! driver also drains the buffer mid-stream: [`Self::num_entries`] crosses
//! the budget the live write path allows its dirty cells, and the driver
//! spills the buffer into the cells (see `wal_replay`) instead of growing
//! without bound.
//!
//! `P` is the value position (native: [`WalPosition`]): the same accumulator
//! serves native replay over WAL offsets and a batch-version replay over
//! version positions, with no other change.

use crate::CellId;
use crate::index::index_table::IndexWalPosition;
use crate::key_shape::{KeyShape, KeySpace, KeyType};
use crate::wal::position::{IndexEntryKind, IndexPosition, WalPosition};
use minibytes::Bytes;
use std::collections::HashMap;

/// Per-cell accumulator. Entries are pushed in WAL order; overwrite
/// resolution is deferred to `apply` time via sort + dedup. The first value
/// position for the cell (used by `mark_dirty` to anchor `last_processed`)
/// is implicit in `entries[0]`.
pub(crate) type CellReplayBuffer<P = WalPosition> = Vec<(Bytes, IndexWalPosition<P>)>;

/// Per-keyspace storage. Variant chosen at construction time based on the
/// key shape — see module doc.
enum KsReplayBuffer<P: IndexPosition = WalPosition> {
    Integer(Vec<CellReplayBuffer<P>>),
    Bytes(HashMap<CellId, CellReplayBuffer<P>>),
}

/// Replay-wide accumulator. Outer slot indexed by keyspace; per-keyspace
/// storage dispatches on key shape (Uniform → Vec, PrefixedUniform → HashMap).
pub(crate) struct ReplayBuffer<P: IndexPosition = WalPosition> {
    by_ks: Vec<KsReplayBuffer<P>>,
    /// Entries held across every keyspace, maintained incrementally so the
    /// driver's budget check does not walk the per-cell slots per frame.
    num_entries: usize,
}

impl<P: IndexPosition> ReplayBuffer<P> {
    pub(crate) fn new(key_shape: &KeyShape) -> Self {
        let by_ks = key_shape
            .iter_ks()
            .map(|ksd| match ksd.key_type() {
                KeyType::Uniform(config) => {
                    let num_cells = config.num_cells(ksd);
                    let mut vec = Vec::with_capacity(num_cells);
                    vec.resize_with(num_cells, Vec::new);
                    KsReplayBuffer::Integer(vec)
                }
                KeyType::PrefixedUniform(_) => KsReplayBuffer::Bytes(HashMap::new()),
            })
            .collect();
        Self {
            by_ks,
            num_entries: 0,
        }
    }

    pub(crate) fn insert<const COUNT: bool>(
        &mut self,
        ks: KeySpace,
        cell: CellId,
        key: Bytes,
        position: P,
    ) {
        // Detach: a zero-copy slice would pin its backing buffer (a
        // multi-MB decompressed `CompressedBatch` body, or a WAL mmap
        // region) for the rest of replay.
        self.cell_mut(ks, cell)
            .push((key.into_owned(), P::tag(position, IndexEntryKind::Modified)));
        if COUNT {
            self.num_entries += 1;
        }
    }

    pub(crate) fn remove<const COUNT: bool>(
        &mut self,
        ks: KeySpace,
        cell: CellId,
        key: Bytes,
        position: P,
    ) {
        self.cell_mut(ks, cell)
            .push((key.into_owned(), P::tag(position, IndexEntryKind::Removed)));
        if COUNT {
            self.num_entries += 1;
        }
    }

    /// Entries held across every keyspace: what the driver's spill budget
    /// bounds.
    pub(crate) fn num_entries(&self) -> usize {
        self.num_entries
    }

    fn cell_mut(&mut self, ks: KeySpace, cell: CellId) -> &mut CellReplayBuffer<P> {
        match (&mut self.by_ks[ks.index()], cell) {
            (KsReplayBuffer::Integer(vec), CellId::Integer(idx)) => &mut vec[idx],
            (KsReplayBuffer::Bytes(map), cell @ CellId::Bytes(_)) => map.entry(cell).or_default(),
            _ => panic!("CellId variant does not match per-keyspace storage type"),
        }
    }

    /// Drop any buffered writes for cells in the inclusive range
    /// `[from_cell, to_cell]`. Used by `WalEntry::DropCells` replay: pre-drop
    /// writes sitting in the buffer would otherwise be applied to
    /// `large_table` after `drop_cells_in_range` had already cleared the
    /// cells, resurrecting the dropped data.
    pub(crate) fn drop_cells_in_range<const COUNT: bool>(
        &mut self,
        ks: KeySpace,
        from_cell: &CellId,
        to_cell: &CellId,
    ) {
        match (&mut self.by_ks[ks.index()], from_cell, to_cell) {
            (KsReplayBuffer::Integer(vec), CellId::Integer(from), CellId::Integer(to)) => {
                let end = (*to).min(vec.len().saturating_sub(1));
                for slot in vec[*from..=end].iter_mut() {
                    if COUNT {
                        self.num_entries -= slot.len();
                    }
                    slot.clear();
                }
            }
            (KsReplayBuffer::Bytes(map), CellId::Bytes(_), CellId::Bytes(_)) => {
                map.retain(|cell, buf| {
                    let drop = cell >= from_cell && cell <= to_cell;
                    if drop && COUNT {
                        self.num_entries -= buf.len();
                    }
                    !drop
                });
            }
            _ => panic!("CellId variant does not match per-keyspace storage type"),
        }
    }

    /// Take this keyspace's cells, leaving its storage empty but usable for a
    /// later spill. Empty cells are filtered out so the apply path doesn't
    /// take a row lock just to discover there's no work. Returns a flat
    /// `Vec<(CellId, CellReplayBuffer)>` regardless of underlying storage
    /// variant — apply code can group by mutex shard uniformly.
    pub(crate) fn take_ks<const COUNT: bool>(
        &mut self,
        ks_idx: usize,
    ) -> Vec<(CellId, CellReplayBuffer<P>)> {
        let taken: Vec<(CellId, CellReplayBuffer<P>)> = match &mut self.by_ks[ks_idx] {
            KsReplayBuffer::Integer(vec) => vec
                .iter_mut()
                .enumerate()
                .filter(|(_, buf)| !buf.is_empty())
                .map(|(idx, buf)| (CellId::Integer(idx), std::mem::take(buf)))
                .collect(),
            KsReplayBuffer::Bytes(map) => std::mem::take(map).into_iter().collect(),
        };
        if COUNT {
            self.num_entries -= taken.iter().map(|(_, buf)| buf.len()).sum::<usize>();
        }
        taken
    }

    pub(crate) fn num_keyspaces(&self) -> usize {
        self.by_ks.len()
    }
}
