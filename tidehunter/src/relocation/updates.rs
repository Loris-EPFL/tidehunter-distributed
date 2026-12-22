use crate::index::index_table::IndexTable;
use crate::wal::position::{IndexPosition, WalPosition};
use minibytes::Bytes;

/// Holds value positions that were relocated.
/// Updates are essentially compare-and-set commands that modify values in
/// the index if they are the same as they were when update was created.
///
/// `P` is the value position; the cut is that position's frontier type, so a
/// batch-version instantiation compares batch versions instead of WAL offsets.
pub struct RelocationUpdates<P: IndexPosition = WalPosition> {
    last_processed: P::Cut,
    updates: Vec<RelocationUpdate<P>>,
}

/// One compare-and-set: re-point `reduced_key` to `new_value` if its entry
/// still holds the position the copy was made from.
pub(crate) struct RelocationUpdate<P: IndexPosition> {
    reduced_key: Bytes,
    /// The exact position the copy was made from, for a copy of a record
    /// that already sits in a side WAL. `None` for a copy of a main-WAL
    /// record, which is identified by the relocation frontier instead.
    old_value: Option<P>,
    new_value: P,
}

impl<P: IndexPosition> RelocationUpdate<P> {
    pub(crate) fn reduced_key(&self) -> &Bytes {
        &self.reduced_key
    }
}

impl<P: IndexPosition> RelocationUpdates<P> {
    /// `last_processed` is the index frontier captured when the pass started.
    pub(crate) fn new(last_processed: P::Cut) -> Self {
        Self {
            last_processed,
            updates: Default::default(),
        }
    }

    /// The copy of a main-WAL record below the relocation frontier.
    pub fn add(&mut self, reduced_key: Bytes, new_value: P) {
        self.updates.push(RelocationUpdate {
            reduced_key,
            old_value: None,
            new_value,
        });
    }

    /// The copy of the side-WAL record at `old_value`.
    pub fn add_exact(&mut self, reduced_key: Bytes, old_value: P, new_value: P) {
        self.updates.push(RelocationUpdate {
            reduced_key,
            old_value: Some(old_value),
            new_value,
        });
    }

    pub(crate) fn push(&mut self, update: RelocationUpdate<P>) {
        self.updates.push(update);
    }

    /// Apply relocation updates to the index table. Returns whether any
    /// position was re-pointed: an update whose key is absent, or whose
    /// entry no longer holds the position the copy was made from, leaves
    /// the table untouched.
    ///
    /// Compare-and-set, in one of two forms:
    ///
    /// - The copy of a main-WAL record re-points an entry only if it still
    ///   holds a main-WAL (G0) offset below the relocation frontier.
    ///   `last_processed` is a G0 offset, always below the generation flag
    ///   bit, so the raw comparison also rejects every flagged position by
    ///   construction: an entry already re-pointed to a side WAL (by this
    ///   pass reading a stale snapshot, or by a previous pass) is never
    ///   demoted back. This is intended — the comparison doubles as the
    ///   generation check.
    /// - The copy of a side-WAL record (side-WAL reclamation) re-points an
    ///   entry only if it still holds exactly the position the copy was made
    ///   from. A key written since holds a G0 position, which never equals
    ///   a flagged one.
    pub(crate) fn apply(self, index: &mut IndexTable<P>) -> bool {
        let mut changed = false;
        for update in self.updates {
            index.apply_update(&update.reduced_key, |v| {
                if P::relocation_holds(*v, update.old_value, self.last_processed) {
                    let kind = P::kind(*v);
                    *v = P::tag(update.new_value, kind);
                    changed = true;
                }
            });
        }
        changed
    }

    /// The updates, for callers that split them across the levels holding
    /// their keys.
    pub(crate) fn into_updates(self) -> impl Iterator<Item = RelocationUpdate<P>> {
        self.updates.into_iter()
    }

    pub fn last_processed(&self) -> P::Cut {
        self.last_processed
    }

    pub fn is_empty(&self) -> bool {
        self.updates.is_empty()
    }
}
