//! Test build of the value reader's hooks: injected failures and counters.

use crate::distributed::storage::LocalDbError;
use crate::distributed::types::PhysicalValueAddress;
use parking_lot::Mutex;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

/// Codes of [`Hooks::read_many_fault`].
pub(super) const NO_FAULT: u8 = 0;
pub(super) const NOT_FOUND: u8 = 1;
pub(super) const OTHER: u8 = 2;
pub(super) const TIMED_OUT: u8 = 3;

/// A test's one-shot action before a fetch that then fails as retired.
type Retire = Box<dyn FnOnce() + Send>;

/// Hooks of one value reader.
#[derive(Default)]
pub(super) struct Hooks {
    /// Failure of every batched fetch, one of the codes above. `Relaxed`: a
    /// knob set by the test thread between operations.
    pub(super) read_many_fault: AtomicU8,
    /// Failure of every single fetch.
    pub(super) read_fault: Mutex<Option<io::ErrorKind>>,
    /// One-shot hook of the next single fetch: it runs, then that fetch fails
    /// as a retired member.
    pub(super) retire_next: Mutex<Option<Retire>>,
    /// Owner that never answers, with the batches that asked it.
    pub(super) dead_owner: Mutex<Option<(usize, usize)>>,
    /// Members asked from owners by single and page fetches, the two reads of
    /// an iterator.
    pub(super) fetched_members: AtomicU64,
    /// Page fetches.
    pub(super) fetched_pages: AtomicU64,
    /// Value cache lookups that found the value, and those that did not.
    pub(super) cache_hits: AtomicU64,
    pub(super) cache_misses: AtomicU64,
}

impl Hooks {
    pub(super) fn before_fetch(&self) -> Result<(), LocalDbError> {
        if let Some(kind) = *self.read_fault.lock() {
            return Err(LocalDbError::with_kind(kind, "test: injected read failure"));
        }
        // The guard drops with this statement: the hook may read.
        let hook = self.retire_next.lock().take();
        if let Some(hook) = hook {
            hook();
            return Err(LocalDbError::with_kind(
                io::ErrorKind::NotFound,
                "test: the member was retired",
            ));
        }
        self.fetched_members.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Every batched fetch fails, so a test can drive the fallback without a
    /// retired owner file.
    pub(super) fn before_batch_read(&self) -> Result<(), LocalDbError> {
        let kind = match self.read_many_fault.load(Ordering::Relaxed) {
            NO_FAULT => return Ok(()),
            NOT_FOUND => io::ErrorKind::NotFound,
            TIMED_OUT => io::ErrorKind::TimedOut,
            _ => io::ErrorKind::PermissionDenied,
        };
        Err(LocalDbError::with_kind(
            kind,
            "test-injected batched fetch failure",
        ))
    }

    pub(super) fn looked_up(&self, hit: bool) {
        let count = if hit {
            &self.cache_hits
        } else {
            &self.cache_misses
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn page_fetch(&self, members: usize) {
        self.fetched_pages.fetch_add(1, Ordering::Relaxed);
        self.fetched_members
            .fetch_add(members as u64, Ordering::Relaxed);
    }

    pub(super) fn before_batch_submit(
        &self,
        wanted: &[(usize, usize, PhysicalValueAddress)],
    ) -> Result<(), LocalDbError> {
        if let Some((node, batches)) = self.dead_owner.lock().as_mut()
            && wanted.iter().any(|(owner, ..)| owner == node)
        {
            *batches += 1;
            return Err(LocalDbError::with_kind(
                io::ErrorKind::TimedOut,
                "test-injected dead owner",
            )
            .with_late_owners([*node]));
        }
        Ok(())
    }
}
