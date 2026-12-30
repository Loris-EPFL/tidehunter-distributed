//! The points where tests observe the controller pool and inject failures. A
//! production build has this empty version.
use std::io;
use std::sync::Condvar;

#[derive(Default)]
pub(super) struct PoolHooks;

impl PoolHooks {
    /// The error this connect attempt fails with, if one is injected.
    #[inline]
    pub(super) fn before_connect(&self) -> Option<io::Error> {
        None
    }
}

/// Lives in the pool state, so it is updated under the pool lock.
#[derive(Default)]
pub(super) struct StateHooks;

impl StateHooks {
    /// A caller is about to park on a pending or closing entry.
    #[inline]
    pub(super) fn parked(&mut self, _changed: &Condvar) {}
}

#[derive(Default)]
pub(super) struct LeaseHooks;

impl LeaseHooks {
    /// What the liveness probe reports instead of reading the kernel.
    #[inline]
    pub(super) fn lost_override(&self) -> Option<bool> {
        None
    }
}
