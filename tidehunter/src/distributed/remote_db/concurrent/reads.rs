//! Point and batch reads of the concurrent facade: an index position at the
//! publication watermark, then the owner read of the member frame it names.
//!
//! The reads themselves live on [`RemoteDatabase`](super::super::RemoteDatabase)
//! so the single-owner and the shared handle run one implementation; this module
//! fixes the cut (the watermark sampled at the call).

use super::ConcurrentRemoteDatabase;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::KeySpace;
use minibytes::Bytes;

impl ConcurrentRemoteDatabase {
    /// Presence at the live cut. A write acknowledged before the call is
    /// visible; a newer write may be too. Index-only unless the keyspace indexes a reduction of the key
    /// (then the member's own key decides, as native's `exists`).
    ///
    /// # Errors
    /// Returns key/schema validation errors or an observed authority failure.
    pub(crate) fn contains(&self, ks: KeySpace, key: &[u8]) -> Result<bool, LocalDbError> {
        self.database.exists_at_cut(ks, key, self.table.live_cut())
    }

    /// Presence for several keys at the live cut, without filling the native
    /// per-cell value LRU. The reduced-key full-member check is the same as
    /// in `get_many`.
    ///
    /// # Errors
    /// Returns an observed authority failure or a failed owner page.
    pub(crate) fn contains_many<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
    ) -> Result<Vec<Result<bool, LocalDbError>>, LocalDbError> {
        let values = self
            .database
            .get_many_at_cut(ks, keys, self.table.live_cut(), false)?;
        Ok(values
            .into_iter()
            .map(|value| value.map(|value| value.is_some()))
            .collect())
    }

    /// One key: an index lookup at the live cut (every inserted entry behind
    /// the batch fence), then either the native per-cell LRU's resident value
    /// or the owner read of the member frame the position names. The lookup is
    /// cut-checked: the LRU answers only when the key is unchanged since the
    /// watermark.
    ///
    /// The owner may retire the file between the lookup and the fetch (release
    /// is an unlink and a directory sync, with no reader pin), so a missing
    /// record is looked up again: the lookup at the same cut then names the
    /// relocated copy, or nothing. A record that stays missing is absent below
    /// the retired start of its stream and the typed `value evicted during
    /// read` error otherwise (see `ValueReader::read_with_resolve`).
    ///
    /// # Errors
    /// Returns key, admission, authority, transport, or value-integrity errors.
    pub fn get(&self, ks: KeySpace, key: &[u8]) -> Result<Option<Bytes>, LocalDbError> {
        self.database
            .get_at_cut(ks, key, self.table.live_cut(), true)
    }

    /// Any number of keys, each looked up at the live cut as [`Self::get`] does,
    /// so the call is not a snapshot: a resident value answers with no owner
    /// contact and every miss is fetched in one batched owner read per owner
    /// (see `RemoteDatabase::get_many_at_cut`). A retired member is retried
    /// per slot through the scalar path, as native `multi_get`'s per-key
    /// `Db::get` does. An invalid key fails only its own slot.
    ///
    /// # Errors
    /// Returns an observed authority failure or a failed owner page.
    pub(crate) fn get_many<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        self.database
            .get_many_at_cut(ks, keys, self.table.live_cut(), true)
    }
}
