//! Lookups: resolving a key at a cut, pinning a cut, and walking cells.

use super::{LIVE_CUT, ResolvedValue, TableInner};
use crate::cell::CellId;
use crate::distributed::hybrid::loader::CutLatch;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::index::index_format::IndexIterCaches;
use crate::iterators::IteratorResult;
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::{GetResult, LevelStamp};
use crate::wal::position::IndexCut;
use minibytes::Bytes;

impl TableInner {
    /// The index lookup behind [`Self::get_value`], for a caller that has
    /// reduced the key, so that a read hashes a hashed key once.
    pub(crate) fn resolve_value(
        &self,
        ks: KeySpace,
        reduced: &[u8],
        cut: BatchVersion,
    ) -> Result<Option<ResolvedValue>, LocalDbError> {
        self.resolve_value_stamped(ks, reduced, cut, None)
    }

    /// [`Self::resolve_value`] that also puts into `stamp` what a refill of
    /// the answered position needs, when the keyspace has a value cache and a
    /// live read walks the on-disk index for it.
    ///
    /// A `cut` other than [`LIVE_CUT`] must be held by a latch
    /// ([`Self::pin_checkpoint`]): an overwrite drops the versions no held or
    /// later cut reads.
    pub(crate) fn resolve_value_stamped(
        &self,
        ks: KeySpace,
        reduced: &[u8],
        cut: BatchVersion,
        stamp: Option<&mut LevelStamp>,
    ) -> Result<Option<ResolvedValue>, LocalDbError> {
        let context = self.contexts.ks_context(ks);
        // A live read takes native's order: the value cache first, then the
        // index. Every applied entry is below `LIVE_CUT`, so the cut-checked
        // lookup would name the same value and only probe the index first.
        let found = if cut == LIVE_CUT {
            let stamp = stamp.filter(|_| context.ks_config.value_cache_size().is_some());
            self.table
                .get_stamped(context, reduced, self.loader.as_ref(), stamp)?
        } else {
            self.table
                .get_checkpoint_cached(context, reduced, cut, self.loader.as_ref())?
        };
        match found {
            GetResult::WalPosition(position) => Ok(position
                .is_valid()
                .then_some(ResolvedValue::Position(position))),
            GetResult::NotFound => Ok(None),
            GetResult::Value(full_key, value) => {
                Ok(Some(ResolvedValue::Resident { full_key, value }))
            }
        }
    }

    /// Pins the current publication cut as a read view (native `DbCheckpoint`).
    ///
    /// The cut is the publication watermark, which is monotone and advances only
    /// after every member of every batch below it is inserted: a committed
    /// prefix, so no wait is needed. A latch must be in the flush frontier's
    /// minimum for the whole interval in which a flusher could promote past the
    /// cut, so the pin latches low first:
    ///
    /// 1. latch `NONE`: from here every frontier a flusher computes is `<= NONE`
    ///    (it can only no-op, A11);
    /// 2. sample the publication watermark: it is `>=` every frontier computed
    ///    before step 1, because those are `<= applied <= published` at their
    ///    instant and `published` is monotone;
    /// 3. install the real latch at the sample **before** releasing the low
    ///    one, so there is never an instant with no latch in the minimum.
    ///
    /// Latching the sample after taking it would leave a window in which a
    /// flusher saw `applied > cut` and no latch, promoted past `cut`, and folded
    /// the version this view must still read. Sampling `last_processed()`
    /// instead is wrong for the same reason.
    pub(crate) fn pin_checkpoint(&self) -> (BatchVersion, CutLatch) {
        let low = self
            .hooks
            .pins_low()
            .then(|| self.cuts.pin_cut(<BatchVersion as IndexCut>::NONE));
        // `pin_cut` ends with a SeqCst fence after storing the latch, so this
        // sample cannot be satisfied from before the latch became visible; the
        // flusher's `last_processed` fences the same way before it reads the
        // latch (`CutLatches::publish_min`).
        let cut = self.current();
        self.hooks.after_pin_sample();
        let latch = self.cuts.pin_cut(cut);
        drop(low);
        (cut, latch)
    }

    /// Installs a value the coordinator just fetched from its owner into the
    /// native per-cell LRU, exactly as native `Db::get` does after a WAL record
    /// read.
    ///
    /// `reduced` is the index key the LRU is keyed by; `position` is the member
    /// position the fetch resolved; `full_key` is the key the member carries,
    /// which a reducing keyspace compares before serving it. A keyspace without
    /// a value cache has no LRU and this is a no-op.
    ///
    /// Only a position that is still the key's latest fills the LRU
    /// ([`LargeTable::refill_lru`]): a remote fetch can outlive a publication
    /// that supersedes it, and the cut check serves a resident value on the
    /// premise that it is the key's latest.
    pub(crate) fn refill_value(
        &self,
        ks: KeySpace,
        reduced: Bytes,
        position: VersionPosition,
        full_key: Bytes,
        value: Bytes,
    ) {
        self.refill_resolved(ks, reduced, position, &LevelStamp::new(), full_key, value);
    }

    /// [`Self::refill_value`] with the stamp [`Self::resolve_value_stamped`]
    /// took, which also lets a key that only the on-disk index holds fill the
    /// cache, as native's read does.
    pub(crate) fn refill_resolved(
        &self,
        ks: KeySpace,
        reduced: Bytes,
        position: VersionPosition,
        stamp: &LevelStamp,
        full_key: Bytes,
        value: Bytes,
    ) {
        let context = self.contexts.ks_context(ks);
        self.table.refill_lru(
            context,
            reduced,
            (position, stamp),
            full_key,
            value,
            self.loader.as_ref(),
        );
    }

    /// The next index entry of a cell, as of `cut` when one is given.
    ///
    /// Index level only: the caller resolves a position through the value path
    /// and advances past an entry its owner no longer holds, exactly as native
    /// `Db::next_entry` does after a failed record read. An unlatched live walk
    /// (`cut: None`) also consults the native per-cell value LRU, as native
    /// `Db::next_entry` does, and yields the resident value instead of a
    /// position; a latched walk (`cut: Some`) never consults it, as native
    /// `DbCheckpoint::next_entry` never does.
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors native `LargeTable::next_entry`, which takes the same list plus the loader"
    )]
    pub(crate) fn next_entry(
        &self,
        ks: KeySpace,
        cell: CellId,
        prev_key: Option<Bytes>,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
        cut: Option<BatchVersion>,
    ) -> Result<Option<IteratorResult<ResolvedValue>>, LocalDbError> {
        let context = self.contexts.ks_context(ks);
        let Some(result) = self.table.next_entry(
            context,
            cell,
            prev_key,
            self.loader.as_ref(),
            end_cell_exclusive,
            reverse,
            cache,
            cut,
        )?
        else {
            return Ok(None);
        };
        let value = match result.value {
            GetResult::WalPosition(position) => ResolvedValue::Position(position),
            GetResult::Value(full_key, value) => ResolvedValue::Resident { full_key, value },
            GetResult::NotFound => {
                return Err(LocalDbError::new(
                    "native index walk returned an entry without a position",
                ));
            }
        };
        Ok(Some(IteratorResult {
            cell: result.cell,
            key: result.key,
            value,
        }))
    }

    /// The next cell of a keyspace, in walk order.
    pub(crate) fn next_cell(
        &self,
        ks: &KeySpaceDesc,
        cell: &CellId,
        reverse: bool,
    ) -> Option<CellId> {
        let context = self.contexts.ks_context(ks.id());
        self.table.next_cell(context, cell, reverse)
    }
}
