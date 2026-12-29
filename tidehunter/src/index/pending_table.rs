use crate::WalPosition;
use minibytes::Bytes;
use std::collections::HashMap;
use tidehunter_sync_core::pending::{CommitFlag, CommitState};

/// PendingTable stores key-value pairs that can be committed at once via Transaction.
///
/// `insert` and `remove` install values associated with a shared `Transaction`.
/// `Transaction::commit` makes those entries eligible for promotion together.
///
/// The same transaction may stage multiple updates to the same or different keys.
/// Transaction can be used across different PendingTables.
///
/// If transaction is dropped without call to Transaction::commit, pending updates are discarded.
/// After commit, `take_committed` returns the corresponding values. Table access
/// still requires exclusive ownership or the existing native cell synchronization;
/// the transaction flag does not make this collection a concurrent map.
///
/// `V` separates publication from the representation of an index reference. Native
/// callers retain `WalPosition` by default; the experimental backend can stage
/// logical references through the same transaction machinery. This table does not
/// compare versions, establish durability or implement a persistent index.
pub struct PendingTable<V = WalPosition> {
    data: HashMap<Bytes, Vec<PendingUpdate<V>>>,
    len: usize,
}

/// Smallest capacity [`PendingTable::shrink_if_sparse`] acts on. Everyday
/// batches leave a cell's map far below it, so only a bulk load ever pays
/// for a shrink.
const SHRINK_MIN_CAPACITY: usize = 1024;

#[derive(Default)]
pub struct Transaction {
    status: CommitFlag,
    committed: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CommittedChange<V = WalPosition> {
    pub key: Bytes,
    /// True if change was modification, false if change was deletion
    pub is_modified: bool,
    pub value: V,
    /// `(full_key, value)` for LRU cache updates. None for deletions or if LRU is not configured.
    pub lru_update: Option<(Bytes, Bytes)>,
}

#[derive(Clone)]
struct PendingUpdateInner<V> {
    update: V,
    lru_update: Option<(Bytes, Bytes)>,
}

#[derive(Clone)]
struct PendingUpdate<V> {
    transaction_status: CommitFlag,
    is_modified: bool,
    inner: PendingUpdateInner<V>,
}

// Deriving Default would unnecessarily require V: Default. A pending table has
// no values until the caller supplies one, including logical references that
// deliberately have no sentinel/default identity.
impl<V> Default for PendingTable<V> {
    fn default() -> Self {
        Self {
            data: HashMap::new(),
            len: 0,
        }
    }
}

impl<V: Copy> PendingTable<V> {
    pub fn insert(
        &mut self,
        key: Bytes,
        position: V,
        lru_update: Option<(Bytes, Bytes)>,
        transaction: &Transaction,
    ) {
        self.insert_pending(key, true, position, lru_update, transaction);
    }

    pub fn remove(&mut self, key: Bytes, position: V, transaction: &Transaction) {
        self.insert_pending(key, false, position, None, transaction);
    }

    fn insert_pending(
        &mut self,
        key: Bytes,
        is_modified: bool,
        position: V,
        lru_update: Option<(Bytes, Bytes)>,
        transaction: &Transaction,
    ) {
        self.len += 1;
        let update = PendingUpdate::new(
            transaction.status.clone(),
            is_modified,
            position,
            lru_update,
        );
        self.data.entry(key).or_default().push(update);
    }

    pub fn take_committed_for(&mut self, key: &Bytes) -> (Vec<CommittedChange<V>>, usize) {
        self.take_committed_for_with(key, true)
    }

    /// Hybrid variant: does not pre-size the result vector, so a reader
    /// meeting a large uncommitted batch allocates nothing. Native keeps the
    /// pre-sized [`Self::take_committed_for`] unchanged.
    pub(crate) fn take_committed_for_lazy(
        &mut self,
        key: &Bytes,
    ) -> (Vec<CommittedChange<V>>, usize) {
        self.take_committed_for_with(key, false)
    }

    fn take_committed_for_with(
        &mut self,
        key: &Bytes,
        preallocate: bool,
    ) -> (Vec<CommittedChange<V>>, usize) {
        let Some(updates) = self.data.get_mut(key) else {
            return (vec![], 0);
        };
        let mut committed = if preallocate {
            Vec::with_capacity(updates.len())
        } else {
            Vec::new()
        };
        let removed = Self::do_take_committed(key, updates, &mut committed);
        self.len = self.len.checked_sub(removed).expect("len overflow");
        if updates.is_empty() {
            self.data.remove(key);
            self.shrink_if_sparse();
        }
        (committed, removed)
    }

    pub fn take_committed(&mut self) -> (Vec<CommittedChange<V>>, usize) {
        self.take_committed_with(true)
    }

    /// Hybrid variant: see [`Self::take_committed_for_lazy`].
    pub(crate) fn take_committed_lazy(&mut self) -> (Vec<CommittedChange<V>>, usize) {
        self.take_committed_with(false)
    }

    fn take_committed_with(&mut self, preallocate: bool) -> (Vec<CommittedChange<V>>, usize) {
        let mut committed = if preallocate {
            Vec::with_capacity(self.len)
        } else {
            Vec::new()
        };
        let mut total_removed = 0;
        self.data.retain(|key, updates| {
            let removed = Self::do_take_committed(key, updates, &mut committed);
            self.len = self.len.checked_sub(removed).expect("len overflow");
            total_removed += removed;
            !updates.is_empty()
        });
        self.shrink_if_sparse();
        (committed, total_removed)
    }

    /// Shrinks the map once it uses less than a quarter of a capacity of at
    /// least [`SHRINK_MIN_CAPACITY`]; an empty map is freed outright.
    ///
    /// Removing entries never shrinks a map, and a bulk load that walks the
    /// key space in order (formal snapshot restore) parks a whole batch in
    /// one cell for a single promotion, so without this every cell it passes
    /// through keeps the buckets of its largest batch for as long as the cell
    /// exists (7-15 MB per cell for 100k-key batches). Maps below the
    /// threshold are left alone, so a steadily written cell never reallocates
    /// its pending table on promotion.
    fn shrink_if_sparse(&mut self) {
        let capacity = self.data.capacity();
        if capacity >= SHRINK_MIN_CAPACITY && self.data.len() * 4 < capacity {
            self.data.shrink_to(self.data.len() * 2);
        }
    }

    /// Take committed updates for a given key, add them to given vector
    /// and return number of entries removed.
    /// Number of removed entries and number of added updates may differ because
    /// some transactions might be reverted.
    fn do_take_committed(
        key: &Bytes,
        updates: &mut Vec<PendingUpdate<V>>,
        committed: &mut Vec<CommittedChange<V>>,
    ) -> usize {
        let mut removed = 0;
        updates.retain(|update| {
            match update.transaction_status.state() {
                CommitState::Pending => return true,
                CommitState::Committed => {
                    let committed_change = CommittedChange {
                        key: key.clone(),
                        is_modified: update.is_modified,
                        value: update.inner.update,
                        lru_update: update.inner.lru_update.clone(),
                    };
                    committed.push(committed_change);
                }
                CommitState::Reverted => {}
            }
            removed += 1;
            false
        });
        removed
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Discards every COMMITTED and REVERTED update, retaining PENDING ones.
    ///
    /// A dropped cell must forget batches that would otherwise resurrect when a
    /// later promotion applied them, but a batch that is still PENDING must
    /// survive: native `drop_cells_in_range` can run between another batch's
    /// `apply_pending_batch` and its `Transaction::commit`, and dropping that
    /// batch's staged rows would let the commit succeed with its rows gone.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn discard_finished(&mut self) -> usize {
        let mut removed = 0;
        self.data.retain(|_, updates| {
            updates.retain(|update| {
                if update.transaction_status.state() == CommitState::Pending {
                    return true;
                }
                removed += 1;
                false
            });
            !updates.is_empty()
        });
        self.len = self.len.checked_sub(removed).expect("len overflow");
        self.shrink_if_sparse();
        removed
    }
}

impl Transaction {
    pub fn commit(mut self) {
        self.status.commit();
        self.committed = true;
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if !self.committed {
            self.status.revert();
        }
    }
}

impl<V> PendingUpdate<V> {
    fn new(
        transaction_status: CommitFlag,
        is_modified: bool,
        position: V,
        lru_update: Option<(Bytes, Bytes)>,
    ) -> Self {
        let inner = PendingUpdateInner {
            update: position,
            lru_update,
        };
        Self {
            transaction_status,
            is_modified,
            inner,
        }
    }
}

#[cfg(test)]
mod tests;
