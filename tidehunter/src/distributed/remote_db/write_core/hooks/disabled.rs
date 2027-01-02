use super::super::core::{PublisherState, WriteCore};
use super::super::sequencer::{Slot, SlotData};
use crate::distributed::remote_db::concurrent::OwnerCharge;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::Client;
use parking_lot::MutexGuard;
use std::sync::Weak;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct CoreHooks {}

impl CoreHooks {
    #[inline]
    pub(crate) fn expire_write_deadline(&self, deadline: Instant, _submitted: Instant) -> Instant {
        deadline
    }

    #[inline]
    pub(crate) fn before_wait(&self) {}

    #[inline]
    pub(crate) fn before_release(&self) {}

    #[inline]
    pub(crate) fn pinned_owners(&self) -> Option<(usize, usize)> {
        None
    }

    #[inline]
    pub(crate) fn after_grant(&self, _timeout: Duration) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(crate) fn before_initialise(&self) {}

    #[inline]
    pub(crate) fn after_initialise(&self) {}

    #[inline]
    pub(crate) fn before_preparation(
        &self,
        _timeout: Duration,
        _admitted: impl FnOnce() -> u64,
    ) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(crate) fn encoding(&self, _sequence: u64) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn drain_waits(&self, _core: &WriteCore, _next: u64) {}

    #[inline]
    pub(crate) fn stop_timeout(&self) -> Option<Duration> {
        None
    }

    #[inline]
    pub(crate) fn skip_shutdown_checkpoint(&self) -> bool {
        false
    }

    /// An error stands in for the shutdown snapshot.
    #[inline]
    pub(crate) fn shutdown_checkpoint(&self) -> Option<LocalDbError> {
        None
    }

    #[inline]
    pub(crate) fn before_writer_close(&self) {}

    #[inline]
    pub(crate) fn before_publish(&self) {}

    #[inline]
    pub(in crate::distributed::remote_db::write_core) fn handoff_wait(&self, _slot: &Slot) {}

    #[inline]
    pub(crate) fn publication_held(&self, _sequence: u64) -> bool {
        false
    }

    #[inline]
    pub(crate) fn terminal_return(&self, _owner: &OwnerCharge) {}

    #[inline]
    pub(crate) fn claim_won(&self, _sequence: u64) {}

    #[inline]
    pub(crate) fn before_confirmed_mark(&self) -> impl Fn() + Clone + Send + 'static {
        || {}
    }

    #[inline]
    pub(crate) fn before_apply(&self) {}

    #[inline]
    pub(crate) fn publication_starts(&self, _sequence: u64) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(crate) fn publication_inserted(&self) {}

    #[inline]
    pub(crate) fn before_published_check(&self) {}

    #[inline]
    pub(crate) fn published_transition(&self, _sequence: u64) {}

    #[inline]
    pub(crate) fn terminal_captured(&self, _sequence: u64) {}

    #[inline]
    pub(crate) fn suppress_backlog_wakes(&self) -> bool {
        false
    }

    #[inline]
    pub(crate) fn caller_parks(&self) {}

    #[inline]
    pub(in crate::distributed::remote_db::write_core) fn caller_woke(
        &self,
        _data: &mut MutexGuard<'_, SlotData>,
        _slot: &Slot,
    ) {
    }

    #[inline]
    pub(crate) fn warm(&self, _sequence: u64) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(crate) fn warmed(&self) {}
}

/// The publication actor received a control message and has consumed nothing.
#[inline]
pub(in crate::distributed::remote_db) fn actor_woke(_core: &Weak<WriteCore>) {}

/// The worker is about to wait for an adoption reply.
#[inline]
pub(crate) fn adoption_wait(_client: &mut Client) {}

/// Exact membership of every formed group.
#[derive(Default)]
pub(crate) struct FormedGroups {}

impl FormedGroups {
    #[inline]
    pub(crate) fn record(&self, _sequences: &[u64], _outstanding: usize) {}
}

/// Whether the worker's extent queue was full.
#[derive(Default)]
pub(crate) struct ExtentMerges {}

impl ExtentMerges {
    #[inline]
    pub(crate) fn record(&self, _span: u64) {}
}

/// Tells a test that a thread reached a wait.
#[derive(Default)]
pub(crate) struct Probe {}

impl Probe {
    #[inline]
    pub(crate) fn fire(&self) {}
}

/// A test's request to the publication actor. No value of it exists outside
/// tests.
pub(crate) enum TestRequest {}

impl TestRequest {
    #[inline]
    pub(in crate::distributed::remote_db) fn serve(self, _state: &mut PublisherState) {
        match self {}
    }
}
