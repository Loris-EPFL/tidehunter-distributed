//! Test access to the value reader: a single read and the arming of its hooks.

use super::super::ValueReader;
use super::super::hooks;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::remote_db::pending_read::ReadService;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::KeySpace;
use minibytes::Bytes;
use std::io;
use std::sync::atomic::Ordering;

impl ValueReader {
    /// Resolve the value stored for `position`.
    ///
    /// `Ok(None)` means the position holds a tombstone: the newest write for the
    /// key is a delete, so the value path has nothing to return. A CRC mismatch
    /// or a failed fetch is an error, never a value.
    ///
    /// There is no re-resolve here: a caller that can re-run the lookup uses
    /// [`Self::read_with_resolve`], and this one fails closed rather than
    /// retrying an address it cannot re-derive.
    ///
    /// `key` is the full key; the member must carry it.
    pub(crate) fn read(
        &self,
        ks: KeySpace,
        key: &[u8],
        position: VersionPosition,
    ) -> Result<Option<Bytes>, LocalDbError> {
        self.read_position(ks, key, position)
    }

    pub(crate) fn fetched_members_for_test(&self) -> u64 {
        self.hooks.fetched_members.load(Ordering::Relaxed)
    }

    pub(crate) fn fetched_pages_for_test(&self) -> u64 {
        self.hooks.fetched_pages.load(Ordering::Relaxed)
    }

    pub(crate) fn cache_hits(&self) -> u64 {
        self.hooks.cache_hits.load(Ordering::Relaxed)
    }

    pub(crate) fn cache_misses(&self) -> u64 {
        self.hooks.cache_misses.load(Ordering::Relaxed)
    }

    /// Arm or clear a failure of every single fetch.
    #[cfg(feature = "test_methods")]
    pub(crate) fn set_read_fault_for_test(&self, kind: Option<io::ErrorKind>) {
        *self.hooks.read_fault.lock() = kind;
    }

    /// Run `before` in the next single fetch, then fail it as a retired member.
    pub(crate) fn retire_next_read_for_test(&self, before: Box<dyn FnOnce() + Send>) {
        *self.hooks.retire_next.lock() = Some(before);
    }

    /// Arm or clear a failure of every [`Self::read_many`] call. `TimedOut`
    /// fails the whole batch; any other kind makes it re-read per slot.
    pub(crate) fn set_read_many_fault_for_test(&self, kind: Option<io::ErrorKind>) {
        let code = match kind {
            None => hooks::NO_FAULT,
            Some(io::ErrorKind::NotFound) => hooks::NOT_FOUND,
            Some(io::ErrorKind::TimedOut) => hooks::TIMED_OUT,
            Some(_) => hooks::OTHER,
        };
        self.hooks.read_many_fault.store(code, Ordering::Relaxed);
    }

    pub(crate) fn service_for_test(&self) -> &ReadService {
        &self.lanes
    }

    /// Fail every batched read that asks `node` as timed out on it, and count
    /// those batches.
    pub(crate) fn set_dead_owner_for_test(&self, node: Option<usize>) {
        *self.hooks.dead_owner.lock() = node.map(|node| (node, 0));
    }

    pub(crate) fn dead_owner_batches_for_test(&self) -> usize {
        self.hooks
            .dead_owner
            .lock()
            .map_or(0, |(_, batches)| batches)
    }
}
