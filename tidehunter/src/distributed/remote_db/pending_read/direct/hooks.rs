//! The points where the tests of the direct read path observe and perturb it.
//! Every hook is empty in this file and [`ReadHooks`] has no size; a test
//! build takes `tests/hooks.rs`, which defines the same names with state.

use super::{ActiveCall, Client, LiveReadCache, LocalDbError, ReadPlan, WaitNotify};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

#[derive(Default)]
pub(super) struct ReadHooks;

impl ReadHooks {
    /// The byte budget of the admissions, given the configured one.
    #[inline]
    pub(super) fn max_bytes(&self, configured: usize) -> usize {
        configured
    }

    /// A control actor is about to own `client`.
    #[inline]
    pub(super) fn owner_starting(&self, _client: &Arc<Mutex<Client>>) {}

    /// The control actor of owner `node` runs.
    #[inline]
    pub(super) fn owner_started(&self, _node: usize) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(super) fn ring_created(&self) {}

    /// Whether the warm path must not use the snapshots for the next call.
    #[inline]
    pub(super) fn resolve_cold(&self) -> bool {
        false
    }

    /// Whether this resolve must ask the control actor; consumes the request.
    #[inline]
    pub(super) fn take_resolve_cold(&self) -> bool {
        false
    }

    #[inline]
    pub(super) fn resolve_sent(&self) {}

    /// Whether to wake the owner's waiters before this blocked wait.
    #[inline]
    pub(super) fn take_wake_before_blocked_wait(&self) -> bool {
        false
    }

    /// A blocked wait ended; `timed_out` when no wake ended it.
    #[inline]
    pub(super) fn blocked_wait(&self, _timed_out: bool) {}

    /// A call is counted as active and holds nothing else yet.
    #[inline]
    pub(super) fn read_entered(&self) {}

    #[inline]
    pub(super) fn before_submit(&self, _call: &mut ActiveCall<'_, '_>) {}

    /// The call's reads are submitted and nothing is reaped yet.
    #[inline]
    pub(super) fn submitted(
        &self,
        _call: &mut ActiveCall<'_, '_>,
        _now: &mut Instant,
    ) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// The stop polls once more for the active calls.
    #[inline]
    pub(super) fn stop_polled(&self) {}

    /// Whether the reaper must leave its rings alone for now.
    #[inline]
    pub(super) fn reaper_held(&self, _stopping: &AtomicBool) -> bool {
        false
    }
}

/// A command only tests send to a control actor.
pub(super) enum HookCommand {}

impl HookCommand {
    pub(super) fn run(
        self,
        _cache: &mut LiveReadCache,
        _client: &Mutex<Client>,
        _wait: &WaitNotify,
        _publish: impl FnOnce(&LiveReadCache, &Client),
    ) {
        match self {}
    }
}

/// The block bytes one admitted call is counted with.
#[derive(Default)]
pub(super) struct BlockCount;

impl BlockCount {
    #[inline]
    pub(super) fn admit(&mut self, _hooks: &ReadHooks, _plan: &ReadPlan) {}

    #[inline]
    pub(super) fn release(&mut self, _hooks: &ReadHooks) {}
}
